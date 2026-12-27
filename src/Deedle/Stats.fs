namespace Deedle

open System
open System.Collections.Generic

open Deedle.Internal

// ------------------------------------------------------------------------------------
// StatsHelpers module contains various helper functions that are used in the Stats
// type. We put all the public functionality in a type to allow overloading.
// ------------------------------------------------------------------------------------

/// <exclude />
module StatsInternal =
  // ------------------------------------------------------------------------------------
  // Implementation internals - moving window functionality
  // ------------------------------------------------------------------------------------

  let toFloat : obj -> float = Convert.ToDouble

  /// Apply transformation on series elements. The projection function `proj` always
  /// returns `float`, but may return `nan` to indicate that the value is not available.
  /// The resulting sequence should have the same number of values as the input sequence
  let applySeriesProj (proj: float opt seq -> float[]) (series:Series<'K, float>) : Series<'K, float> =
    let newData =
      series.Vector.DataSequence
      |> proj
      |> series.VectorBuilder.Create
    Series(series.Index, newData, series.VectorBuilder, series.IndexBuilder)

  /// Like `applySeriesProj`, but accepts a series of any value type and converts lazily
  /// to `float opt` before passing to `proj`, avoiding an intermediate `Series<'K, float>`.
  /// Must be non-inline so the internal `Series(...)` constructor is called from the library.
  let applySeriesProjLazy (proj: float opt seq -> float[]) (series:Series<'K, 'V>) : Series<'K, float> =
    let newData =
      series.Vector.DataSequence
      |> Seq.map (fun v -> if v.HasValue then OptionalValue(toFloat v.Value) else OptionalValue.Missing)
      |> proj
      |> series.VectorBuilder.Create
    Series(series.Index, newData, series.VectorBuilder, series.IndexBuilder)

  /// Helper for moving window calculations (adopted from `Seq.windowed` in F# code base)
  /// When calling `finit`, we do not copy the array - this is fine, because the function
  /// is internal, so `finit` must not keep a reference to the array
  ///
  /// # Parameters
  ///   - `winSize` - The size of the window to create
  ///   - `finit` takes the first fully populated window array to an initial state
  ///   - `fupdate` takes the current state, incoming observation,
  ///      and out-going observation to the next state
  ///   - `ftransf` takes the current state to the current output
  ///
  /// Returns a `float[]` of the same length as the source sequence.
  let movingWindowFn winSize finit fupdate ftransf (source: seq<_>) =
    [|
      let arr = Array.zeroCreate winSize
      let mutable r = winSize - 1
      let mutable i = 0
      let mutable isInit = false
      let mutable state = Unchecked.defaultof<_>
      use e = source.GetEnumerator()
      while e.MoveNext() do
        let curr = e.Current
        let outg = arr.[i]
        arr.[i] <- curr
        i <- (i + 1) % winSize
        if r = 0 then
          if not isInit then
            state <- arr |> finit
            isInit <- true
          else
            state <- fupdate state curr outg
          yield ftransf state
        else
          r <- r - 1
          yield nan
    |]

  /// When calculating moments, this record is used to keep track of the
  /// count (`nobs`), sum of values (`sum`), sum of squares (`sum2`),
  /// sum of values to the power of 3 and 3 (`sum3` and `sum4`)
  type Sums = { nobs: float; sum: float; sump2: float; sump3: float; sump4: float }

  /// Given an initial array of values, calculate the initial `Sums` value
  /// (only required elements of `Sums` are calculated based on `moment`)
  let initSumsDense moment (init: float []) =
    let count = init |> Array.length |> float
    let sum   = if moment < 1 then 0.0 else init |> Array.sum
    let sump2 = if moment < 2 then 0.0 else init |> Array.sumBy (fun x -> x * x)
    let sump3 = if moment < 3 then 0.0 else init |> Array.sumBy (fun x -> x * x * x)
    let sump4 = if moment < 4 then 0.0 else init |> Array.sumBy (fun x -> x * x * x * x)
    { nobs = count; sum = sum; sump2 = sump2; sump3 = sump3; sump4 = sump4 }

  /// Given an existing `state` of type `Sums`, new incoming element and
  /// an old outgoing element, update the sums value
  /// (only required elements of `Sums` are calculated based on `moment`)
  let updateSumsDense moment state curr outg =
    let sum   = if moment < 1 then 0.0 else state.sum + curr - outg
    let sump2 = if moment < 2 then 0.0 else state.sump2 + curr * curr - outg * outg
    let sump3 = if moment < 3 then 0.0 else state.sump3 + curr * curr * curr - outg * outg * outg
    let sump4 = if moment < 4 then 0.0 else state.sump4 + curr * curr * curr * curr - outg * outg * outg * outg
    { state with sum = sum; sump2 = sump2; sump3 = sump3; sump4 = sump4 }

  /// Pick only available values from the input array and call `initSumsDense`
  /// (no need to handle `nan` values, because those are returned as Missing by Deedle)
  /// Throws a `FormatException` or an `InvalidCastException` if the value type
  /// is not convertible to floating point number.
  let inline initSumsSparse moment (init: 'V opt []) =
    let mutable nobs = 0.0
    let mutable sum = 0.0
    let mutable sump2 = 0.0
    let mutable sump3 = 0.0
    let mutable sump4 = 0.0
    for v in init do
      match OptionalValue.asOption v with
      | Some x ->
        let f = toFloat x
        nobs <- nobs + 1.0
        if moment >= 1 then sum <- sum + f
        if moment >= 2 then sump2 <- sump2 + f * f
        if moment >= 3 then sump3 <- sump3 + f * f * f
        if moment >= 4 then sump4 <- sump4 + f * f * f * f
      | None -> ()
    { nobs = nobs; sum = sum; sump2 = sump2; sump3 = sump3; sump4 = sump4 }

  /// Update `Sums` value using `updateSumsDense`, but handle the case
  /// when removing/adding value that is missing (`OptionalValue.Missing`)
  let updateSumsSparse moment state curr outg =
    match curr, outg with
    | OptionalValue.Present x, OptionalValue.Present y -> updateSumsDense moment state x y
    | OptionalValue.Present x, OptionalValue.Missing   -> { updateSumsDense moment state x 0.0 with nobs = state.nobs + 1.0 }
    | OptionalValue.Missing,   OptionalValue.Present y -> { updateSumsDense moment state 0.0 y with nobs = state.nobs - 1.0 }
    | OptionalValue.Missing,   OptionalValue.Missing   -> state

  /// O(n) moving window aggregation that never removes values from an accumulator.
  /// The input is split into blocks of `winSize` elements; every window is a suffix of
  /// the previous block merged with a prefix of the current one. Each result therefore
  /// depends only on the values inside the window, which avoids the catastrophic
  /// cancellation caused by subtracting outgoing values from running totals.
  /// Yields nan for the first `winSize-1` elements.
  let private movingMergeFn winSize (empty: 'S) (add: 'S -> 'T -> 'S) (merge: 'S -> 'S -> 'S) (ftransf: 'S -> float) (source: seq<'T>) =
    [|
      let block : 'T[] = Array.zeroCreate winSize
      // suffix.[i] aggregates elements i .. winSize-1 of the previous block
      let suffix : 'S[] = Array.create winSize empty
      let mutable prefix = empty
      let mutable pos = 0
      let mutable isFirstBlock = true
      for curr in source do
        block.[pos] <- curr
        prefix <- add prefix curr
        if pos = winSize - 1 then
          yield ftransf prefix
          let mutable acc = empty
          for i = winSize - 1 downto 1 do
            acc <- add acc block.[i]
            suffix.[i] <- acc
          prefix <- empty
          pos <- 0
          isFirstBlock <- false
        else
          if isFirstBlock then yield nan
          else yield ftransf (merge suffix.[pos + 1] prefix)
          pos <- pos + 1
    |]

  /// Struct version of `Sums`, to avoid allocations while aggregating windows
  [<Struct>]
  type private SumsAcc = { n: float; s1: float; s2: float; s3: float; s4: float }

  /// Moving window calculation of `Sums`, used by `applyMovingSumsTransform`
  let movingSumsFn moment winSize (proj: Sums -> float) (source: seq<float opt>) =
    let empty = { n = 0.0; s1 = 0.0; s2 = 0.0; s3 = 0.0; s4 = 0.0 }
    let add acc v =
      match v with
      | OptionalValue.Present x ->
          { n = acc.n + 1.0
            s1 = if moment < 1 then 0.0 else acc.s1 + x
            s2 = if moment < 2 then 0.0 else acc.s2 + x * x
            s3 = if moment < 3 then 0.0 else acc.s3 + x * x * x
            s4 = if moment < 4 then 0.0 else acc.s4 + x * x * x * x }
      | OptionalValue.Missing -> acc
    let merge a b = { n = a.n + b.n; s1 = a.s1 + b.s1; s2 = a.s2 + b.s2; s3 = a.s3 + b.s3; s4 = a.s4 + b.s4 }
    let result a = proj { nobs = a.n; sum = a.s1; sump2 = a.s2; sump3 = a.s3; sump4 = a.s4 }
    movingMergeFn winSize empty add merge result source

  /// Apply moving window transformation based on `Sums` calculation. The `proj` function
  /// calculates the statistics from `Sums` value and the `moment` specifies which of the
  /// `Sums` properties are calculated during the processing.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  let inline applyMovingSumsTransform moment winSize (proj: Sums -> float) (series:Series<'K,'V>) =
    if winSize <= 0 then invalidArg "windowSize" "Window must be positive"
    // Use applySeriesProjLazy to stream values without materialising an intermediate Series<'K,float>.
    applySeriesProjLazy (movingSumsFn moment winSize proj) series

  /// Calculate variance from `Sums`; requires `moment=2`
  let varianceSums s =
    let v = (s.nobs * s.sump2 - s.sum * s.sum) / (s.nobs * s.nobs - s.nobs)
    if v < 0.0 then nan else v

  /// Calculate skewness from `Sums`; requires `moment=3`
  let skewSums s =
    let a = s.sum / s.nobs
    let b = s.sump2 / s.nobs - a * a
    let c = s.sump3 / s.nobs - a * a * a - 3.0 * a * b
    let r = b |> sqrt
    if b = 0.0 || s.nobs < 3.0 then nan
    else (sqrt (s.nobs * (s.nobs - 1.0)) * c) / ((s.nobs - 2.0) * pown r 3)

  /// Calculate kurtosis from `Sums`; requires `moment=4`
  let kurtSums s =
    let a = s.sum / s.nobs
    let r = a * a
    let b = s.sump2 / s.nobs - r
    let r = r * a
    let c = s.sump3 / s.nobs - r - 3.0 * a * b
    let r = r * a
    let d = s.sump4 / s.nobs - r - 6.0 * b * a * a - 4.0 * c * a
    if b = 0.0 || s.nobs < 4.0 then nan
    else
      let k = (s.nobs * s.nobs - 1.0) * d / (b * b) - 3.0 * (pown (s.nobs - 1.0) 2)
      k / ((s.nobs - 2.0) * (s.nobs - 3.0))

  // ------------------------------------------------------------------------------------
  // Implementation internals - moving minimum and maximum
  // ------------------------------------------------------------------------------------

  /// O(n) moving min/max calculator
  ///
  /// Keeps double-ended queue of values sorted acording to the specified order,
  /// such that the front is the min/max value. During the iteration, new value is
  /// added to the end (and all values that are greater/smaller than the new value
  /// are removed before it is appended).
  let movingMinMaxHelper winSize cmp (s:seq<OptionalValue<_>>) =
    [|
      let mutable i = 0
      let q = Deque()
      for v in s do
        // invariant: all values in deque are strictly ascending (min) or descending (max)
        // invariant: all values in deque are in the current window (fst q.[i] > !i)
        i <- i + 1
        // remove from front any values that fell out of moving window
        while q.Count > 0 && i >= fst q.First do
          q.RemoveFirst() |> ignore
        if v.HasValue then
          // remove from back any values >= (min) or <= (max) compared to current obs
          while q.Count > 0 && (cmp (snd q.Last) v.Value) do q.RemoveLast() |> ignore
          // append new obs to back
          q.Add( (i + winSize, v.Value) )
          // return min/max value at front
          yield snd q.First
        else
          yield if q.IsEmpty then nan else snd q.First
    |]

  // ------------------------------------------------------------------------------------
  // Implementation internals - moving median
  // ------------------------------------------------------------------------------------

  /// Moving median calculator using a circular buffer.
  /// Yields nan for the first winSize-1 elements (incomplete windows).
  let movingMedianHelper winSize (source: seq<float opt>) =
    [|
      let window : float opt [] = Array.create winSize OptionalValue.Missing
      let mutable i = 0
      for v in source do
        window.[i % winSize] <- v
        i <- i + 1
        if i >= winSize then
          let vals =
            window
            |> Array.choose (function OptionalValue.Present x -> Some x | _ -> None)
            |> Array.sort
          let n = vals.Length
          if n = 0 then yield nan
          elif n % 2 = 1 then yield vals.[n/2]
          else yield (vals.[n/2-1] + vals.[n/2]) / 2.0
        else
          yield nan
    |]

  // ------------------------------------------------------------------------------------
  // Implementation internals - expanding windows
  // ------------------------------------------------------------------------------------

  /// Helper for expanding window calculations.
  /// Returns a `float[]` of the same length as the source sequence.
  ///
  /// # Parameters
  ///   - `initState` - the initial state of the computation
  ///   - `fupdate` - takes the current state and incoming observation to the next state
  ///   - `ftransf` - takes the current state to the current output
  ///   - `source` - the input sequence to process
  let expandingWindowFn initState fupdate ftransf (source: seq<_>) =
    [|
      let mutable state = initState
      for x in source do
        state <- fupdate state x
        yield ftransf state
    |]

  /// Represents the moments as calculated during online processing
  /// (`nobs` is the count, `sum` is the sum, `M1` to `M4` are moments)
  type Moments = {
    nobs : float
    sum  : float
    M1   : float
    M2   : float
    M3   : float
    M4   : float
  }

  /// Updates the moments using the Knuth/Welford algorithm for online stats updating
  /// (See: http://en.wikipedia.org/wiki/Algorithms_for_calculating_variance#Online_algorithm)
  let updateMoments state x =
    let { nobs = nobs; sum = sum; M1 = M1; M2 = M2; M3 = M3; M4 = M4 } = state
    let n1 = nobs
    let n = nobs + 1.0
    let delta = x - M1
    let delta_n = delta / n
    let delta_n2 = delta_n * delta_n
    let term1 = delta * delta_n * n1
    let M1 = M1 + delta_n
    let M4 = M4 + term1 * delta_n2 * (n * n - 3.0 * n + 3.0) + 6.0 * delta_n2 * M2 - 4.0 * delta_n * M3
    let M3 = M3 + term1 * delta_n * (n - 2.0) - 3.0 * delta_n * M2
    let M2 = M2 + term1
    let s = sum + x
    { nobs = n; sum = s; M1 = M1; M2 = M2; M3 = M3; M4 = M4 }

  /// Updates the moments using `updateMoments`, but skips over missing values
  let updateMomentsSparse state curr =
    match curr with
    | OptionalValue.Present x -> updateMoments state x
    | OptionalValue.Missing   -> state

  /// Moments of the values shifted by `Origin` (the first value added). Shifting keeps
  /// precision when the data has a large offset compared to its spread.
  [<Struct>]
  type private ShiftedMoments = { Origin : float; Shifted : Moments }

  let private emptyMoments = { nobs = 0.0; sum = 0.0; M1 = 0.0; M2 = 0.0; M3 = 0.0; M4 = 0.0 }

  let private addShifted state v =
    match v with
    | OptionalValue.Present x ->
        let origin = if state.Shifted.nobs = 0.0 then x else state.Origin
        { Origin = origin; Shifted = updateMoments state.Shifted (x - origin) }
    | OptionalValue.Missing -> state

  /// Combines the moments of two disjoint sets of observations (Pebay, 2008)
  let private mergeShifted a b =
    let ma, mb = a.Shifted, b.Shifted
    if mb.nobs = 0.0 then a
    elif ma.nobs = 0.0 then b
    else
      let na, nb = ma.nobs, mb.nobs
      let n = na + nb
      let offset = b.Origin - a.Origin
      let delta = offset + (mb.M1 - ma.M1)
      let dn = delta / n
      let term = delta * dn * na * nb
      let m2 = ma.M2 + mb.M2 + term
      let m3 = ma.M3 + mb.M3 + term * dn * (na - nb) + 3.0 * dn * (na * mb.M2 - nb * ma.M2)
      let m4 =
        ma.M4 + mb.M4 + term * dn * dn * (na * na - na * nb + nb * nb)
        + 6.0 * dn * dn * (na * na * mb.M2 + nb * nb * ma.M2)
        + 4.0 * dn * (na * mb.M3 - nb * ma.M3)
      { Origin = a.Origin
        Shifted = { nobs = n; sum = ma.sum + mb.sum + nb * offset; M1 = ma.M1 + dn * nb; M2 = m2; M3 = m3; M4 = m4 } }

  /// Moving window calculation of `Moments`, used by `applyMovingMomentsTransform`.
  /// The `M1` and `sum` fields passed to `proj` are relative to an arbitrary origin,
  /// so `proj` must only use `nobs`, `M2`, `M3` and `M4`.
  let movingCentralMomentsFn winSize (proj: Moments -> float) (source: seq<float opt>) =
    let empty = { Origin = 0.0; Shifted = emptyMoments }
    movingMergeFn winSize empty addShifted mergeShifted (fun s -> proj s.Shifted) source

  /// Apply moving window transformation based on central moments (see `movingCentralMomentsFn`).
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  let inline applyMovingMomentsTransform winSize (proj: Moments -> float) (series:Series<'K,'V>) =
    if winSize <= 0 then invalidArg "windowSize" "Window must be positive"
    applySeriesProjLazy (movingCentralMomentsFn winSize proj) series

  /// Calculate variance from `Moments`
  let varianceMoments (m: Moments) =
    if m.nobs < 2.0 then nan else m.M2 / (m.nobs - 1.0)

  /// Calculate skewness from `Moments`
  let skewMoments (m: Moments) =
    let b = m.M2 / m.nobs
    if b = 0.0 || m.nobs < 3.0 then nan
    else (sqrt (m.nobs * (m.nobs - 1.0)) * (m.M3 / m.nobs)) / ((m.nobs - 2.0) * pown (sqrt b) 3)

  /// Calculate kurtosis from `Moments`
  let kurtMoments (m: Moments) =
    let b = m.M2 / m.nobs
    if b = 0.0 || m.nobs < 4.0 then nan
    else
      let k = (m.nobs * m.nobs - 1.0) * (m.M4 / m.nobs) / (b * b) - 3.0 * (pown (m.nobs - 1.0) 2)
      k / ((m.nobs - 2.0) * (m.nobs - 3.0))

  /// Given a series, calculates expanding moments (using online `updateMoments`)
  /// The specified `proj` function is used to calculate the resulting value
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  let inline applyExpandingMomentsTransform (proj: Moments -> float) (series:Series<'K,'V>) =
    let initMoments = {nobs = 0.0; sum = 0.0; M1 = 0.0; M2 = 0.0; M3 = 0.0; M4 = 0.0 }
    let calcSparse = expandingWindowFn initMoments updateMomentsSparse proj
    // Use applySeriesProjLazy to stream values without materialising an intermediate Series<'K,float>.
    applySeriesProjLazy calcSparse series


  // ------------------------------------------------------------------------------------
  // Statistics calculated over the entire series
  // ------------------------------------------------------------------------------------

  /// Returns all values of a series as an array of `OptionalValue`s
  let valuesAllOpt (series:Series<_, _>) =
    series.Vector.DataSequence |> Array.ofSeq

  /// Calculates minimum or maximum using the specified function 'f'
  /// Returns None when there are no values or Some.
  let inline trySeriesExtreme f (series:Series<'K, 'V>) =
    let mutable res = Unchecked.defaultof<_>
    let mutable initialized = false
    for v in series.Vector.DataSequence do
      if v.HasValue then
        res <- if initialized then f res v.Value else v.Value
        initialized <- true
    if initialized then Some res else None

  /// Returns the nth smallest element from the specified array.
  /// (QuickSelect implementation based on: http://en.wikipedia.org/wiki/Quickselect)
  let quickSelectInplace n (arr:float[]) =
    let inline swap a b =
      let t = arr.[b]
      arr.[b] <- arr.[a]
      arr.[a] <- t

    let partition left right pivotIndex =
      let pivotValue = arr.[pivotIndex]
      swap pivotIndex right // Move pivot to end
      let mutable storeIndex = left
      for i = left to right-1 do
        if arr.[i] < pivotValue then
          swap storeIndex i
          storeIndex <- storeIndex + 1
      swap right storeIndex  // Move pivot to its final place
      storeIndex

    let rec select left right =
      if left = right then arr.[left] else
        let pivotIndex = (left + right) / 2
        let pivotIndex = partition left right pivotIndex
        if n = pivotIndex then arr.[n]
        elif n < pivotIndex then select left (pivotIndex - 1)
        else select (pivotIndex + 1) right

    select 0 (arr.Length - 1)


open StatsInternal

/// <summary>
/// The `Stats` type contains functions for fast calculation of statistics over
/// series and frames as well as over a moving and an expanding window in a series.
///
/// The resulting series has the same keys as the input series. When there are
/// no values, or missing values, different functions behave in different ways.
/// Statistics (e.g. mean) return missing value when any value is missing, while min/max
/// functions return the minimal/maximal element (skipping over missing values).
/// </summary>
/// <remarks>
/// <para>Series statistics:</para>
/// <para>
/// Functions such as `count`, `mean`, `kurt` etc. return the
/// statistics calculated over all values of a series. The calculation skips
/// over missing values (or `nan` values), so for example `mean` returns the
/// average of all _present_ values.
/// </para>
/// <para>Frame statistics:</para>
/// <para>
/// The standard functions are exposed as static members and are
/// overloaded. This means that they can be applied to both `Series&lt;'K, float&gt;` and
/// to `Frame&lt;'R, 'C&gt;`. When applied to data frame, the functions apply the
/// statistical calculation to all numerical columns of the frame.
/// </para>
/// <para>Moving windows:</para>
/// <para>
/// Moving window means that the window has a fixed size and moves over the series.
/// In this case, the result of the statisitcs is always attached to the last key
/// of the window. The function names are prefixed with `moving`.
/// </para>
/// <para>Expanding windows:</para>
/// <para>
/// Expanding window means that the window starts as a single-element sized window
/// and expands as it moves over the series. In this case, statistics is calculated
/// for all values up to the current key. This means that the result is attached
/// to the key at the end of the window. The function names are prefixed
/// with `expanding`.
/// </para>
/// <para>Multi-level statistics:</para>
/// <para>
/// For a series with multi-level (hierarchical) index, the
/// functions prefixed with `level` provide a way to apply statistical operation on
/// a single level of the index. (For example you can sum values along the `'K1` keys
/// in a series `Series&lt;'K1 * 'K2, float&gt;` and get `Series&lt;'K1, float&gt;` as the result.)
/// </para>
/// <para>
/// The windowing functions in the `Stats` type support calculations over a fixed-size
/// windows specified by the size of the window. If you need more complex windowing
/// behavior (such as window based on the distance between keys), different handling
/// of boundary, or chunking (calculation over adjacent chunks), you can use chunking and
/// windowing functions from the `Series` module such as `Series.windowSizeInto` or
/// `Series.chunkSizeInto`.
/// </para>
/// </remarks>
/// <category>Frame and series operations</category>

/// <summary>
/// Specifies the extrapolation behavior used by <c>Stats.interpolateLinearWith</c>
/// for keys that fall outside the range of the source series.
/// </summary>
type Extrapolation =
  /// Retain the nearest boundary value. This is the same behavior as
  /// <c>Stats.interpolateLinear</c>.
  | Clamp
  /// Return <c>nan</c> for keys that are outside the source series range.
  | Missing
  /// Continue the boundary slope linearly beyond the series boundaries.
  | Linear

type Stats =

  // ------------------------------------------------------------------------------------
  // Public - moving window functions
  // ------------------------------------------------------------------------------------

  /// Returns a series that contains counts over a moving window of the specified size.
  /// The first `size-1` elements of the returned series are always missing; if the
  /// entire window contains missing values, the result is 0.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the specified series
  /// is not convertible to floating point number.
  ///
  /// <category>Moving windows</category>
  static member inline movingCount size (series:Series<'K, 'V>) : Series<'K, float> =
    applyMovingSumsTransform 0 size (fun s -> s.nobs) series

  /// Returns a series that contains sums over a moving window of the specified size.
  /// The first `size-1` elements of the returned series are always missing; if the
  /// entire window contains missing values, the result is 0.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the specified series
  /// is notconvertible to floating point number.
  ///
  /// <category>Moving windows</category>
  static member inline movingSum size (series:Series<'K, 'V>) : Series<'K, float> =
    applyMovingSumsTransform 1 size (fun s -> s.sum) series

  /// Returns a series that contains means over a moving window of the specified size.
  /// The first `size-1` elements of the returned series are always missing; if the
  /// entire window contains missing values, the result is also missing.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the specified series
  /// is not convertible to floating point number.
  ///
  /// <category>Moving windows</category>
  static member inline movingMean size (series:Series<'K, 'V>) : Series<'K, float> =
    applyMovingSumsTransform 1 size (fun s -> s.sum / s.nobs) series

  /// Returns a series that contains variance over a moving window of the specified size.
  /// The first `size-1` elements of the returned series are always missing; if the
  /// entire window contains missing values, the result is also missing.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the specified series
  /// is not convertible to floating point number.
  ///
  /// <category>Moving windows</category>
  static member inline movingVariance size (series:Series<'K, 'V>) : Series<'K, float> =
    applyMovingMomentsTransform size varianceMoments series

  /// Returns a series that contains standard deviations over a moving window of the specified size.
  /// The first `size-1` elements of the returned series are always missing; if the
  /// entire window contains missing values, the result is also missing.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the specified series
  /// is not convertible to floating point number.
  ///
  /// <category>Moving windows</category>
  static member inline movingStdDev size (series:Series<'K, 'V>) : Series<'K, float> =
    applyMovingMomentsTransform size (varianceMoments >> sqrt) series

  /// Returns a series that contains skewness over a moving window of the specified size.
  /// The first `size-1` elements of the returned series are always missing; if the
  /// entire window contains missing values, the result is also missing.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the specified series
  /// is not convertible to floating point number.
  ///
  /// <category>Moving windows</category>
  static member inline movingSkew size (series:Series<'K, 'V>) : Series<'K, float> =
    applyMovingMomentsTransform size skewMoments series

  /// Returns a series that contains kurtosis over a moving window of the specified size.
  /// The first `size-1` elements of the returned series are always missing; if the
  /// entire window contains missing values, the result is also missing.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the specified series
  /// is not convertible to floating point number.
  ///
  /// <category>Moving windows</category>
  static member inline movingKurt size (series:Series<'K, 'V>) : Series<'K, float> =
    applyMovingMomentsTransform size kurtMoments series

  /// Returns a series that contains minimum over a moving window of the specified size.
  /// The first `size-1` elements are calculated using smaller windows spanning over `1 .. size-1`
  /// values. If the entire window contains missing values, the result is missing.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  ///
  /// <category>Moving windows</category>
  static member inline movingMin size (series:Series<'K, 'V>) : Series<'K, float> =
    applySeriesProj (movingMinMaxHelper size (>=)) (series |> Series.mapValues toFloat)

  /// Returns a series that contains maximum over a moving window of the specified size.
  /// The first `size-1` elements are calculated using smaller windows spanning over `1 .. size-1`
  /// values. If the entire window contains missing values, the result is missing.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  ///
  /// <category>Moving windows</category>
  static member inline movingMax size (series:Series<'K, 'V>) : Series<'K, float> =
    applySeriesProj (movingMinMaxHelper size (<=)) (series |> Series.mapValues toFloat)

  /// Returns a series that contains median over a moving window of the specified size.
  /// The first `size-1` elements of the returned series are always missing; if the
  /// entire window contains missing values, the result is also missing.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  ///
  /// <category>Moving windows</category>
  static member inline movingMedian size (series:Series<'K, 'V>) : Series<'K, float> =
    if size <= 0 then invalidArg "windowSize" "Window must be positive"
    applySeriesProj (movingMedianHelper size) (series |> Series.mapValues toFloat)

  // ------------------------------------------------------------------------------------
  // Public - expanding window functions
  // ------------------------------------------------------------------------------------

  /// Returns a series that contains counts over expanding windows (the value for
  /// a given key is calculated from all elements with smaller keys).
  ///
  /// <category>Expanding windows</category>
  static member inline expandingCount (series:Series<'K, 'V>) : Series<'K, float> =
    applyExpandingMomentsTransform (fun w -> w.nobs) series

  /// Returns a series that contains sums over expanding windows (the value for
  /// a given key is calculated from all elements with smaller keys); If the
  /// entire window contains no values, the result is 0.
  ///
  /// <category>Expanding windows</category>
  static member inline expandingSum (series:Series<'K, 'V>) : Series<'K, float> =
    applyExpandingMomentsTransform (fun w -> w.sum) series

  /// Returns a series that contains means over expanding windows (the value for
  /// a given key is calculated from all elements with smaller keys); If the
  /// entire window contains no values, the result is missing.
  ///
  /// <category>Expanding windows</category>
  static member inline expandingMean (series:Series<'K, 'V>) : Series<'K, float> =
    applyExpandingMomentsTransform (fun w ->
      if w.nobs < 1.0 then nan else w.M1) series

  /// Returns a series that contains variance over expanding windows (the value for
  /// a given key is calculated from all elements with smaller keys); If the
  /// entire window contains fewer than 2 values, the result is missing.
  ///
  /// <category>Expanding windows</category>
  static member inline expandingVariance (series:Series<'K, 'V>) : Series<'K, float> =
    let toVar w =
      if w.nobs < 2.0 then nan
      else w.M2 / (w.nobs - 1.0)
    applyExpandingMomentsTransform toVar series

  /// Returns a series that contains standard deviation over expanding windows (the
  /// value for a given key is calculated from all elements with smaller keys); If the
  /// entire window contains fewer than 2 values, the result is missing.
  ///
  /// <category>Expanding windows</category>
  static member inline expandingStdDev (series:Series<'K, 'V>) : Series<'K, float> =
    let toStdDev w =
      if w.nobs < 2.0 then nan
      else w.M2 / (w.nobs - 1.0) |> sqrt
    applyExpandingMomentsTransform toStdDev series

  /// Returns a series that contains skewness over expanding windows (the value for
  /// a given key is calculated from all elements with smaller keys); If the
  /// entire window contains fewer than 3 values, the result is missing.
  ///
  /// <category>Expanding windows</category>
  static member inline expandingSkew (series:Series<'K, 'V>) : Series<'K, float> =
    // population -> sample estimate
    let toEstSkew w =
      if w.nobs < 3.0 then nan else
        let adjust = (sqrt (w.nobs * (w.nobs - 1.0))) / (w.nobs - 2.0)
        adjust * (sqrt w.nobs) * w.M3 / (w.M2 ** 1.5)
    applyExpandingMomentsTransform toEstSkew series

  /// Returns a series that contains kurtosis over expanding windows (the value for
  /// a given key is calculated from all elements with smaller keys); If the
  /// entire window contains fewer than 4 values, the result is missing.
  ///
  /// <category>Expanding windows</category>
  static member inline expandingKurt (series:Series<'K, 'V>) : Series<'K, float> =
    // population -> sample estimate
    let toEstKurt w =
      if w.nobs < 4.0 then nan else
        let adjust p = (6.0 + p * (w.nobs + 1.0)) * (w.nobs - 1.0) / ((w.nobs - 2.0) * (w.nobs - 3.0))
        adjust ((w.nobs * w.M4) / (w.M2 * w.M2) - 3.0)
    applyExpandingMomentsTransform toEstKurt series

  /// Returns a series that contains minimum over an expanding window. The value
  /// for a key _k_ in the returned series is the minimum from all elements with
  /// smaller keys.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  ///
  /// <category>Expanding windows</category>
  static member inline expandingMin (series:Series<'K, 'V>) : Series<'K, float> =
    let calcSparse (source: float opt seq) =
      [|
        let mutable m = nan
        for v in source do
          match v with
          | OptionalValue.Present x -> if Double.IsNaN(m) then m <- x else m <- min x m
          | OptionalValue.Missing -> ()
          yield m
      |]
    applySeriesProj calcSparse (series |> Series.mapValues toFloat)

  /// Returns a series that contains maximum over an expanding window. The value
  /// for a key _k_ in the returned series is the maximum from all elements with
  /// smaller keys.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  ///
  /// <category>Expanding windows</category>
  static member inline expandingMax (series:Series<'K, 'V>) : Series<'K, float> =
    let calcSparse (source: float opt seq) =
      [|
        let mutable m = nan
        for v in source do
          match v with
          | OptionalValue.Present x -> if Double.IsNaN(m) then m <- x else m <- max x m
          | OptionalValue.Missing -> ()
          yield m
      |]
    applySeriesProj calcSparse (series |> Series.mapValues toFloat)

  /// Returns a series that contains median over an expanding window. The value
  /// for a key _k_ in the returned series is the median from all elements with
  /// smaller keys.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  ///
  /// <category>Expanding windows</category>
  static member inline expandingMedian (series:Series<'K, 'V>) : Series<'K, float> =
    let calcSparse (source: float opt seq) =
      [|
        let values = ResizeArray<float>()
        for v in source do
          match v with
          | OptionalValue.Present x -> values.Add(x)
          | OptionalValue.Missing -> ()
          let sorted = values.ToArray() |> Array.sort
          let n = sorted.Length
          if n = 0 then yield nan
          elif n % 2 = 1 then yield sorted.[n/2]
          else yield (sorted.[n/2-1] + sorted.[n/2]) / 2.0
      |]
    applySeriesProj calcSparse (series |> Series.mapValues toFloat)


  // ------------------------------------------------------------------------------------
  // Public - standard statistics on series
  // ------------------------------------------------------------------------------------

  /// Returns the number of the values in a series. This excludes missing values
  /// and values created from `Double.NaN` etc.
  ///
  /// <category>Series statistics</category>
  static member inline count (series:Series<'K, 'V>) = series.ValueCount

  /// Returns the sum of the values in a series. The function skips over missing values
  /// and `NaN` values. When there are no available values, the result is NaN.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  /// Full-series Stats always pull every value (O(N) on a virtual series).
  /// Slice first if you only need a window: `Stats.sum series.[lo .. hi]` is O(slice).
  ///
  /// <category>Series statistics</category>
  static member inline sum (series:Series<'K, 'V>) =
    series.Values |> Seq.fold (fun sum v ->
      if Double.IsNaN sum then toFloat v else sum + toFloat v) nan

  /// Sum that operates only any appropriate numeric type. When there are no available
  /// values, the result is zero of the approriate numeric type.
  ///
  /// <category>Series statistics</category>
  static member inline numSum (series:Series<'K, 'V>) =
    series.Values |> Seq.sum

  /// Returns the mean of the values in a series. The function skips over missing values
  /// and `NaN` values. When there are no available values, the result is NaN.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  ///
  /// <category>Series statistics</category>
  static member inline mean (series:Series<'K, 'V>) =
    let sums = initSumsSparse 1 (valuesAllOpt series)
    sums.sum / sums.nobs

  /// Returns the variance of the values in a series. The function skips over missing values
  /// and `NaN` values. When there are less than 2 values, the result is NaN.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  ///
  /// <category>Series statistics</category>
  static member inline variance (series:Series<'K, 'V>) =
    varianceSums (initSumsSparse 2 (valuesAllOpt series))

  /// Returns the standard deviation of the values in a series. The function skips over
  /// missing values and `NaN` values. When there are less than 2 values, the result is NaN.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  ///
  /// <category>Series statistics</category>
  static member inline stdDev (series:Series<'K, 'V>) =
    sqrt (varianceSums (initSumsSparse 2 (valuesAllOpt series)))

  /// Returns the skewness of the values in a series. The function skips over missing
  /// values and `NaN` values. When there are less than 3 values, the result is NaN.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  ///
  /// <category>Series statistics</category>
  static member inline skew (series:Series<'K, 'V>) =
    skewSums (initSumsSparse 3 (valuesAllOpt series))

  /// Returns the kurtosis of the values in a series. The function skips over missing
  /// values and `NaN` values. When there are less than 4 values, the result is NaN.
  ///
  /// <category>Series statistics</category>
  static member inline kurt (series:Series<'K, 'V>) =
    kurtSums (initSumsSparse 4 (valuesAllOpt series))

  /// Returns the minimum of the values in a series. The result is an option value.
  /// When the series contains no values, the result is `None`.
  ///
  /// <category>Series statistics</category>
  static member inline tryMin (series:Series<'K, 'V>) =
    trySeriesExtreme min series

  /// Returns the maximum of the values in a series. The result is an option value.
  /// When the series contains no values, the result is `None`.
  ///
  /// <category>Series statistics</category>
  static member inline tryMax (series:Series<'K, 'V>) =
    trySeriesExtreme max series

  /// Returns the minimum of the values in a series. The result is an float value.
  /// When the series contains no values, the result is NaN.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  ///
  /// <category>Series statistics</category>
  static member inline min (series:Series<'K, 'V>) =
    let values = series.Values
    if values |> Seq.isEmpty then
      nan
    else
      values |> Seq.map toFloat |> Seq.min

  /// Returns the maximum of the values in a series. The result is an float value.
  /// When the series contains no values, the result is NaN.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  ///
  /// <category>Series statistics</category>
  static member inline max (series:Series<'K, 'V>) =
    let values = series.Values
    if values |> Seq.isEmpty then
      nan
    else
      values |> Seq.map toFloat |> Seq.max

  /// Returns the number of unique values in a series.
  static member inline uniqueCount (series:Series<'K, 'V>) =
    series.Values |> Seq.distinct |> Seq.length

  /// Returns the key and value of the greatest element in the series. The result
  /// is an optional value. When the series contains no values, the result is `None`.
  ///
  /// <category>Series statistics</category>
  static member inline maxBy f (series:Series<'K, 'T>) =
    if series.ValueCount = 0 then None
    else Some(series |> Series.observations |> Seq.maxBy (snd >> f))

  /// Returns the key and value of the least element in the series. The result
  /// is an optional value. When the series contains no values, the result is `None`.
  ///
  /// <category>Series statistics</category>
  static member inline minBy f (series:Series<'K, 'T>) =
    if series.ValueCount = 0 then None
    else Some(series |> Series.observations |> Seq.minBy (snd >> f))

  /// Returns the median of the elements of the series.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  ///
  /// <category>Series statistics</category>
  static member inline median (series:Series<'K, 'V>) =
    let values = Array.ofSeq series.Values |> Array.map toFloat
    let mid = values.Length / 2
    if values.Length = 0 then nan
    elif values.Length % 2 = 1 then quickSelectInplace mid values
    else
      let a = quickSelectInplace mid values
      let b = quickSelectInplace (mid - 1) values
      (a + b) / 2.0

  /// Returns the series of quantiles of the series. Excel version of quantile,
  /// equivalent to QuantileDefinition.R7 from Math.Net
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  ///
  /// <category>Series statistics</category>
  static member inline quantile (quantiles:float[], series:Series<'K, 'V>) =
    let vals = series.Values |> Seq.toArray |> Array.map toFloat |> Array.sort
    let valsLength = vals |> Array.length

    if valsLength = 0  then
      quantiles |> Array.map(fun q -> string q, nan) |> Series.ofObservations
    else
      quantiles
      |> Array.map(fun q ->
        let quantile =
          if q < 0.0 || q > 1.0 then
            nan
          else if q = 0.0 || valsLength = 1 then
            (Array.min vals)
          else if q = 1.0 then
            (Array.max vals)
          else
            let floatIndex = q * float(valsLength - 1) + 1.0
            let index = int(floatIndex)

            let l = vals.[index - 1]
            let r = vals.[index]

            l + (r - l) * (floatIndex % 1.0)

        string q, quantile
      )
      |> Series.ofObservations

  /// Returns the series of main statistic values of the series.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  ///
  /// <category>Series statistics</category>
  static member inline describe (series:Series<'K, 'V>) =
    let quantileResult = Stats.quantile ([|0.25; 0.5; 0.75|], series)

    Seq.concat [
      [
        "unique", Stats.uniqueCount series |> float
        "mean", Stats.mean series
        "std", Stats.stdDev series
        "min", Stats.min series
      ];
      (Series.observations quantileResult |> Seq.toList);
      [
        "max", Stats.max series
      ]
    ]
    |> Series.ofObservations

  // ------------------------------------------------------------------------------------
  // Series interpolation
  // ------------------------------------------------------------------------------------

  /// <summary>
  /// Returns the sample covariance of the values in two series. The series are aligned
  /// on their keys (inner join) and covariance is computed over all key-aligned,
  /// non-missing pairs. Returns `NaN` when fewer than 2 pairs are available.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of either
  /// series is not convertible to floating point number.
  /// </summary>
  /// <param name="series1">The first input series</param>
  /// <param name="series2">The second input series</param>
  /// <category>Series statistics</category>
  static member inline cov (series1:Series<'K, 'V1>) (series2:Series<'K, 'V2>) =
    let pairs =
      series1.ZipInner(series2).Values
      |> Seq.map (fun (a, b) -> toFloat a, toFloat b)
      |> Array.ofSeq
    let n = float pairs.Length
    if n < 2.0 then nan
    else
      let mx = pairs |> Array.sumBy fst |> fun s -> s / n
      let my = pairs |> Array.sumBy snd |> fun s -> s / n
      pairs |> Array.sumBy (fun (x, y) -> (x - mx) * (y - my)) |> fun s -> s / (n - 1.0)

  /// <summary>
  /// Returns the Pearson correlation coefficient of the values in two series.
  /// The series are aligned on their keys (inner join) and correlation is computed
  /// over all key-aligned, non-missing pairs. Returns `NaN` when fewer than 2 pairs
  /// are available or when either series has zero variance.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of either
  /// series is not convertible to floating point number.
  /// </summary>
  /// <param name="series1">The first input series</param>
  /// <param name="series2">The second input series</param>
  /// <category>Series statistics</category>
  static member inline corr (series1:Series<'K, 'V1>) (series2:Series<'K, 'V2>) =
    let pairs =
      series1.ZipInner(series2).Values
      |> Seq.map (fun (a, b) -> toFloat a, toFloat b)
      |> Array.ofSeq
    let n = float pairs.Length
    if n < 2.0 then nan
    else
      let mx = pairs |> Array.sumBy fst |> fun s -> s / n
      let my = pairs |> Array.sumBy snd |> fun s -> s / n
      let num = pairs |> Array.sumBy (fun (x, y) -> (x - mx) * (y - my))
      let dx  = pairs |> Array.sumBy (fun (x, _) -> pown (x - mx) 2) |> sqrt
      let dy  = pairs |> Array.sumBy (fun (_, y) -> pown (y - my) 2) |> sqrt
      if dx = 0.0 || dy = 0.0 then nan
      else num / (dx * dy)


  /// <summary>
  /// Interpolates an ordered series given a new sequence of keys. The function iterates through
  /// each new key, and invokes a function on the current key, the nearest smaller and larger valid
  /// observations from the series argument. The function must return a new valid float.
  /// </summary>
  /// <param name="keys">Sequence of new keys that forms the index of interpolated results</param>
  /// <param name="f">Function to do the interpolating</param>
  /// <param name="series">The input series to interpolate</param>
  /// <category>Series interoploation</category>
  static member interpolate keys f (series:Series<'K,'T>) =
    let liftedf k (prev:KeyValuePair<_,_> opt) (next:KeyValuePair<_,_> opt) =
      let t1 = prev |> OptionalValue.map (fun kvp -> kvp.Key, kvp.Value) |> OptionalValue.asOption
      let t2 = next |> OptionalValue.map (fun kvp -> kvp.Key, kvp.Value) |> OptionalValue.asOption
      f k t1 t2

    series.Interpolate(keys, Func<_,_,_,_>(liftedf))

  /// <summary>
  /// Linearly interpolates an ordered series given a new sequence of keys.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  /// </summary>
  /// <param name="keys">Sequence of new keys that forms the index of interpolated results</param>
  /// <param name="keyDiff">A function representing "subtraction" between two keys</param>
  /// <param name="series">The input series to interpolate</param>
  /// <category>Series interoploation</category>
  static member inline interpolateLinear keys (keyDiff:'K->'K->float) (series:Series<'K, 'V>) =
    let linearF k a b =
      match a, b with
      | Some x, Some y ->
        if x = y then snd x
        else (snd x) + (keyDiff k (fst x)) / (keyDiff (fst y) (fst x)) * (snd y - snd x)
      | Some x, _      -> snd x
      | _, Some y      -> snd y
      | _              -> raise <| new ArgumentException("Unexpected code path in interpolation")
    series |> Series.mapValues toFloat |> Stats.interpolate keys linearF

  /// <summary>
  /// Linearly interpolates an ordered series given a new sequence of keys, with
  /// configurable extrapolation behavior for keys that fall outside the range of the
  /// original series. Throws a `FormatException` or an `InvalidCastException` if the
  /// value type of the series is not convertible to a floating point number.
  /// </summary>
  /// <param name="keys">Sequence of new keys that forms the index of interpolated results</param>
  /// <param name="keyDiff">A function representing "subtraction" between two keys</param>
  /// <param name="extrapolation">
  /// Specifies the behavior for keys outside the source series range:
  /// <c>Extrapolation.Clamp</c> retains the nearest boundary value (same as
  /// <c>interpolateLinear</c>); <c>Extrapolation.Missing</c> produces <c>nan</c> for
  /// out-of-range keys; <c>Extrapolation.Linear</c> continues the boundary slope.
  /// </param>
  /// <param name="series">The input series to interpolate</param>
  /// <category>Series interoploation</category>
  static member inline interpolateLinearWith keys (keyDiff:'K->'K->float) (extrapolation:Extrapolation) (series:Series<'K, 'V>) =
    let floatSeries = series |> Series.mapValues toFloat
    let n = floatSeries.KeyCount
    // Pre-compute boundary slopes needed for Extrapolation.Linear
    let headSlope =
      if n >= 2 then
        let k0 = floatSeries.GetKeyAt(0)
        let v0 = floatSeries.GetAt(0)
        let k1 = floatSeries.GetKeyAt(1)
        let v1 = floatSeries.GetAt(1)
        Some ((v1 - v0) / (keyDiff k1 k0))
      else None
    let tailSlope =
      if n >= 2 then
        let k0 = floatSeries.GetKeyAt(n - 2)
        let v0 = floatSeries.GetAt(n - 2)
        let k1 = floatSeries.GetKeyAt(n - 1)
        let v1 = floatSeries.GetAt(n - 1)
        Some ((v1 - v0) / (keyDiff k1 k0))
      else None
    let linearF k a b =
      match a, b with
      | Some x, Some y ->
        if x = y then snd x
        else (snd x) + (keyDiff k (fst x)) / (keyDiff (fst y) (fst x)) * (snd y - snd x)
      | Some x, None ->
        // k is beyond the end of the series
        match extrapolation with
        | Clamp   -> snd x
        | Missing -> nan
        | Linear  -> match tailSlope with
                     | Some s -> snd x + s * (keyDiff k (fst x))
                     | None   -> snd x
      | None, Some y ->
        // k is before the start of the series
        match extrapolation with
        | Clamp   -> snd y
        | Missing -> nan
        | Linear  -> match headSlope with
                     | Some s -> snd y + s * (keyDiff k (fst y))
                     | None   -> snd y
      | _ -> raise <| new ArgumentException("Unexpected code path in interpolation")
    floatSeries |> Stats.interpolate keys linearF

  // ------------------------------------------------------------------------------------
  // Statistics calculated over the entire frames' float column series
  // ------------------------------------------------------------------------------------

  /// For each column, returns the number of the values in the column.
  /// This excludes missing values and values created from `Double.NaN` etc.
  ///
  /// <category>Frame statistics</category>
  static member count (frame:Frame<'R, 'C>) =
    frame.Columns |> Series.map (fun _ -> Stats.count)

  /// For each numerical column, returns the sum of the values in the column.
  /// The function skips over missing values and `NaN` values. When there are no
  /// available values, the result is 0.
  ///
  /// <category>Frame statistics</category>
  static member sum (frame:Frame<'R, 'C>) =
    frame.GetColumns<float>() |> Series.map (fun _ -> Stats.sum)

  /// For each numerical column, returns the mean of the values in the column.
  /// The function skips over missing values and `NaN` values. When there are
  /// no available values, the result is NaN.
  ///
  /// <category>Frame statistics</category>
  static member mean (frame:Frame<'R, 'C>) =
    frame.GetColumns<float>() |> Series.map (fun _ -> Stats.mean)

  /// For each numerical column, returns the median of the values in the column.
  ///
  /// <category>Frame statistics</category>
  static member median (frame:Frame<'R, 'C>) =
    frame.GetColumns<float>() |> Series.map (fun _ -> Stats.median)

  /// For each numerical column, returns the standard deviation of the values in the column.
  /// The function skips over missing values and `NaN` values. When there are less than 2 values,
  /// the result is NaN.
  ///
  /// <category>Frame statistics</category>
  static member stdDev (frame:Frame<'R, 'C>) =
    frame.GetColumns<float>() |> Series.map (fun _ -> Stats.stdDev)

  /// For each numerical column, returns the variance of the values in the column.
  /// The function skips over missing values and `NaN` values. When there are less
  /// than 2 values, the result is NaN.
  ///
  /// <category>Frame statistics</category>
  static member variance (frame:Frame<'R, 'C>) =
    frame.GetColumns<float>() |> Series.map (fun _ -> Stats.variance)

  /// For each numerical column, returns the skewness of the values in a series.
  /// The function skips over missing values and `NaN` values. When there are less than 3 values,
  /// the result is NaN.
  ///
  /// <category>Frame statistics</category>
  static member skew (frame:Frame<'R, 'C>) =
    frame.GetColumns<float>() |> Series.map (fun _ -> Stats.skew)

  /// For each numerical column, returns the kurtosis of the values in a series.
  /// The function skips over missing values and `NaN` values. When there are less than 4 values,
  /// the result is NaN.
  ///
  /// <category>Frame statistics</category>
  static member kurt (frame:Frame<'R, 'C>) =
    frame.GetColumns<float>() |> Series.map (fun _ -> Stats.kurt)

  /// For each numerical column, returns the minimal values as a series.
  /// The function skips over missing and `NaN` values. When there are no values,
  /// the result is `NaN`.
  ///
  /// <category>Frame statistics</category>
  static member min (frame:Frame<'R, 'C>) =
    frame.GetColumns<float>() |> Series.map (fun _ s -> Stats.min s)

  /// For each numerical column, returns the maximal values as a series.
  /// The function skips over missing and `NaN` values. When there are no values,
  /// the result is `NaN`.
  ///
  /// <category>Frame statistics</category>
  static member max (frame:Frame<'R, 'C>) =
    frame.GetColumns<float>() |> Series.map (fun _ s -> Stats.max s)

  /// For each column, returns the number of unique values.
  static member uniqueCount (frame: Frame<'R, 'C>) =
    frame.Columns |> Series.map (fun _ -> Stats.uniqueCount)

  /// Returns a frame with summary statistics (unique count, mean, standard
  /// deviation, min, lower quartile, median, upper quartile, max) for each
  /// numerical column of the input frame. Only columns convertible to
  /// <c>float</c> are included; the row keys of the result are the statistic
  /// names ("unique", "mean", "std", "min", "0.25", "0.5", "0.75", "max").
  ///
  /// <category>Frame statistics</category>
  static member describe (frame:Frame<'R, 'C>) =
    frame.GetColumns<float>()
    |> Series.map (fun _ s -> Stats.describe s)
    |> FrameUtils.fromColumns FrameUtils.indexBuilder FrameUtils.vectorBuilder

  /// <summary>
  /// Returns the pairwise Pearson correlation matrix of the numerical columns
  /// in the input frame. Only columns convertible to <c>float</c> are included.
  /// The result is a square <c>Frame&lt;'C, 'C&gt;</c> where entry <c>(c1, c2)</c>
  /// is the correlation coefficient of columns <c>c1</c> and <c>c2</c>.
  /// Diagonal entries are 1.0; off-diagonal entries are NaN when either column
  /// has fewer than 2 non-missing values or zero variance.
  /// </summary>
  /// <param name="frame">The input frame</param>
  /// <category>Frame statistics</category>
  static member corrFrame (frame:Frame<'R, 'C>) =
    let cols = frame.GetColumns<float>() |> Series.observations |> Seq.toArray
    cols
    |> Array.map (fun (c2, s2) ->
        c2, cols |> Array.map (fun (c1, s1) -> c1, Stats.corr s1 s2)
                 |> Series.ofObservations)
    |> Series.ofObservations
    |> FrameUtils.fromColumns FrameUtils.indexBuilder FrameUtils.vectorBuilder

  /// <summary>
  /// Returns the pairwise sample covariance matrix of the numerical columns
  /// in the input frame. Only columns convertible to <c>float</c> are included.
  /// The result is a square <c>Frame&lt;'C, 'C&gt;</c> where entry <c>(c1, c2)</c>
  /// is the sample covariance of columns <c>c1</c> and <c>c2</c>.
  /// Diagonal entries are the sample variance of each column; off-diagonal entries
  /// are NaN when either column has fewer than 2 non-missing values.
  /// </summary>
  /// <param name="frame">The input frame</param>
  /// <category>Frame statistics</category>
  static member covFrame (frame:Frame<'R, 'C>) =
    let cols = frame.GetColumns<float>() |> Series.observations |> Seq.toArray
    cols
    |> Array.map (fun (c2, s2) ->
        c2, cols |> Array.map (fun (c1, s1) -> c1, Stats.cov s1 s2)
                 |> Series.ofObservations)
    |> Series.ofObservations
    |> FrameUtils.fromColumns FrameUtils.indexBuilder FrameUtils.vectorBuilder

  // ------------------------------------------------------------------------------------
  // Statistics applied to a single level of a multi-level indexed series
  // ------------------------------------------------------------------------------------

  /// For each group with equal keys at the level specified by `level`,
  /// returns the number of the values in the group. This excludes missing
  /// values and values created from `Double.NaN` etc.
  ///
  /// <category>Multi-level statistics</category>
  static member inline levelCount (level:'K -> 'L) (series:Series<'K, 'V>) =
    Series.applyLevel level Stats.count series

  /// For each group with equal keys at the level specified by `level`,
  /// returns the sum of the values in the group. The function skips over missing values
  /// and `NaN` values. When there are no available values, the result is 0.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  ///
  /// <category>Multi-level statistics</category>
  static member inline levelSum (level:'K -> 'L) (series:Series<'K, 'V>) =
    Series.applyLevel level Stats.sum series

  /// For each group with equal keys at the level specified by `level`,
  /// returns the mean of the values in the group. The function skips over missing
  /// values and `NaN` values. When there are no available values, the result is NaN.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  ///
  /// <category>Multi-level statistics</category>
  static member inline levelMean (level:'K -> 'L) (series:Series<'K, 'V>) =
    Series.applyLevel level Stats.mean series

  /// For each group with equal keys at the level specified by `level`,
  /// returns the median of the values in the group.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  ///
  /// <category>Multi-level statistics</category>
  static member inline levelMedian (level:'K -> 'L) (series:Series<'K, 'V>) =
    Series.applyLevel level Stats.median series

  /// For each group with equal keys at the level specified by `level`,
  /// returns the standard deviation of the values in the group. The function skips over
  /// missing values and `NaN` values. When there are less than 2 values, the result is NaN.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  ///
  /// <category>Multi-level statistics</category>
  static member inline levelStdDev (level:'K -> 'L) (series:Series<'K, 'V>) =
    Series.applyLevel level Stats.stdDev series

  /// For each group with equal keys at the level specified by `level`,
  /// returns the variance of the values in the group. The function skips over missing
  /// values and `NaN` values. When there are less than 2 values, the result is NaN.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  ///
  /// <category>Multi-level statistics</category>
  static member inline levelVariance (level:'K -> 'L) (series:Series<'K, 'V>) =
    Series.applyLevel level Stats.variance series

  /// For each group with equal keys at the level specified by `level`,
  /// returns the skewness of the values in a series. The function skips over missing
  /// values and `NaN` values. When there are less than 3 values, the result is NaN.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  ///
  /// <category>Multi-level statistics</category>
  static member inline levelSkew (level:'K -> 'L) (series:Series<'K, 'V>) =
    Series.applyLevel level Stats.skew series

  /// For each group with equal keys at the level specified by `level`,
  /// returns the kurtosis of the values in a series. The function skips over missing values
  /// and `NaN` values. When there are less than 4 values, the result is NaN.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  ///
  /// <category>Multi-level statistics</category>
  static member inline levelKurt (level:'K -> 'L) (series:Series<'K, 'V>) =
    Series.applyLevel level Stats.kurt series

  /// For each group with equal keys at the level specified by `level`,
  /// returns the minimum of the values in the group. The function skips over missing
  /// values and `NaN` values. When the group contains no values, the result is NaN.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  ///
  /// <category>Multi-level statistics</category>
  static member inline levelMin (level:'K -> 'L) (series:Series<'K, 'V>) =
    Series.applyLevel level Stats.min series

  /// For each group with equal keys at the level specified by `level`,
  /// returns the maximum of the values in the group. The function skips over missing
  /// values and `NaN` values. When the group contains no values, the result is NaN.
  /// Throws a `FormatException` or an `InvalidCastException` if the value type of the series
  /// is not convertible to floating point number.
  ///
  /// <category>Multi-level statistics</category>
  static member inline levelMax (level:'K -> 'L) (series:Series<'K, 'V>) =
    Series.applyLevel level Stats.max series
