require "json"
require "option_parser"

module DiskFillEtaForecaster
  VERSION = "1.0.0"

  Z_95                     = 1.959964
  MAX_PAIRS                = 250_000
  PAIR_SEED                = 0x5EED_u64
  MIN_EFFECTIVE_N          = 3.0
  MAX_AUTOCORRELATION      = 0.95
  MIN_SEGMENT_POINTS       = 5
  MIN_CYCLES_FOR_SAWTOOTH  = 2
  GLITCH_RUN               = 3
  GAP_FACTOR               = 3.0
  GAP_NOTE_FRACTION        = 0.10
  MS_EPOCH_THRESHOLD       = 1.0e12
  OVERDUE_CYCLE_FACTOR     = 2.0
  CAPACITY_CHANGE_FRACTION = 0.01
  MAD_TO_SIGMA             = 1.4826
  MAX_REPORTED_SECONDS     = 10.0 * 365.0 * 86_400.0
  BAD_EXAMPLE_LIMIT        = 5

  EXIT_OK        = 0
  EXIT_RISK      = 1
  EXIT_USAGE     = 2
  EXIT_BAD_INPUT = 3

  STATUS_ORDER = {"full" => 0, "critical" => 1, "warning" => 2, "insufficient_data" => 3, "ok" => 4}

  record Sample, ts : Float64, used : Float64, capacity : Float64, capacity_source : String, inodes_used : Float64?, inodes_capacity : Float64?

  record Fit, slope : Float64, low : Float64, high : Float64, intercept : Float64, t0 : Float64, n : Int32, n_eff : Float64, noise : Float64 do
    def value_at(t : Float64) : Float64
      intercept + slope * (t - t0)
    end

    def significant_growth? : Bool
      low > 0.0
    end
  end

  class Config
    property full_at : Float64 = 1.0
    property min_points : Int32 = 12
    property min_span_hours : Float64 = 2.0
    property reset_fraction : Float64 = 0.02
    property reset_noise_sigmas : Float64 = 6.0
    property recent_fraction : Float64 = 0.25
    property accel_ratio : Float64 = 1.5
    property warn_hours : Float64 = 72.0
    property crit_hours : Float64 = 12.0
    property stale_minutes : Float64 = 30.0
    property alert_on : String = "point"
    property max_bad_fraction : Float64 = 0.05
    property format : String = "table"
    property fail_on : String = "none"
    property now : Float64? = nil
    property now_latest : Bool = false
    property input : String = "-"

    def validate! : Nil
      raise ArgumentError.new("--full-at must be in (0, 1]") unless full_at > 0.0 && full_at <= 1.0
      raise ArgumentError.new("--min-points must be at least #{MIN_SEGMENT_POINTS}") unless min_points >= MIN_SEGMENT_POINTS
      raise ArgumentError.new("--min-span-hours must be positive") unless min_span_hours > 0.0
      raise ArgumentError.new("--reset-fraction must be in (0, 1)") unless reset_fraction > 0.0 && reset_fraction < 1.0
      raise ArgumentError.new("--reset-sigmas must be positive") unless reset_noise_sigmas > 0.0
      raise ArgumentError.new("--recent-fraction must be in (0, 1)") unless recent_fraction > 0.0 && recent_fraction < 1.0
      raise ArgumentError.new("--accel-ratio must be above 1") unless accel_ratio > 1.0
      raise ArgumentError.new("--crit-hours must be positive") unless crit_hours > 0.0
      raise ArgumentError.new("--warn-hours must be at least --crit-hours") unless warn_hours >= crit_hours
      raise ArgumentError.new("--stale-minutes must be positive") unless stale_minutes > 0.0
      raise ArgumentError.new("--max-bad-fraction must be in [0, 1]") unless max_bad_fraction >= 0.0 && max_bad_fraction <= 1.0
      raise ArgumentError.new("--alert-on must be point or earliest") unless {"point", "earliest"}.includes?(alert_on)
      raise ArgumentError.new("--format must be table or json") unless {"table", "json"}.includes?(format)
      raise ArgumentError.new("--fail-on must be none, warning or critical") unless {"none", "warning", "critical"}.includes?(fail_on)
    end
  end

  module Util
    extend self

    def num(any : JSON::Any?) : Float64?
      return nil unless any
      raw = any.raw
      value = case raw
              when Int64   then raw.to_f64
              when Float64 then raw
              when String  then raw.strip.to_f64?
              else              nil
              end
      return nil unless value
      value.finite? ? value : nil
    end

    def median(values : Array(Float64)) : Float64
      raise ArgumentError.new("median of an empty array") if values.empty?
      median_sorted(values.sort)
    end

    def median_sorted(sorted : Array(Float64)) : Float64
      mid = sorted.size // 2
      sorted.size.odd? ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2.0
    end

    def mad(values : Array(Float64)) : Float64
      return 0.0 if values.empty?
      center = median(values)
      median(values.map { |v| (v - center).abs })
    end
  end

  module Fmt
    extend self

    BYTE_UNITS  = %w(B KiB MiB GiB TiB PiB EiB)
    COUNT_UNITS = ["", "k", "M", "G", "T"]

    def duration(seconds : Float64?) : String
      return "-" if seconds.nil?
      return ">10y" if seconds >= MAX_REPORTED_SECONDS
      s = seconds.round.to_i64
      return "now" if s <= 0
      days = s // 86_400
      hours = (s % 86_400) // 3600
      minutes = (s % 3600) // 60
      if days > 0
        "#{days}d #{hours}h"
      elsif hours > 0
        "#{hours}h #{minutes}m"
      elsif minutes > 0
        "#{minutes}m"
      else
        "#{s}s"
      end
    end

    def scaled(value : Float64, base : Float64, units : Array(String)) : String
      sign = value < 0 ? "-" : ""
      x = value.abs
      i = 0
      while x >= base && i < units.size - 1
        x /= base
        i += 1
      end
      digits = x < 10.0 ? 2 : 1
      unit = units[i]
      unit.empty? ? "#{sign}#{x.round(digits)}" : "#{sign}#{x.round(digits)} #{unit}"
    end

    def amount(resource : String, value : Float64) : String
      resource == "bytes" ? scaled(value, 1024.0, BYTE_UNITS) : scaled(value, 1000.0, COUNT_UNITS)
    end

    def rate(resource : String, per_hour : Float64?) : String
      return "-" if per_hour.nil?
      sign = per_hour > 0 ? "+" : ""
      "#{sign}#{amount(resource, per_hour)}/h"
    end

    def percent(fraction : Float64) : String
      "#{(fraction * 100.0).round(1)}%"
    end
  end

  module TheilSen
    extend self

    def fit(ts : Array(Float64), vs : Array(Float64)) : Fit?
      n = ts.size
      return nil if n < 3 || vs.size != n
      t0 = ts[0]
      slopes = pair_slopes(ts, vs)
      return nil if slopes.size < 2
      slopes.sort!
      slope = Util.median_sorted(slopes)
      intercept = Util.median(Array(Float64).new(n) { |i| vs[i] - slope * (ts[i] - t0) })
      residuals = Array(Float64).new(n) { |i| vs[i] - (intercept + slope * (ts[i] - t0)) }
      rho = lag1_autocorrelation(residuals)
      n_eff = (n * (1.0 - rho) / (1.0 + rho)).clamp(MIN_EFFECTIVE_N, n.to_f64)
      half_width = Z_95 * Math.sqrt(n_eff * (n_eff - 1.0) * (2.0 * n_eff + 5.0) / 18.0)
      pairs_eff = n_eff * (n_eff - 1.0) / 2.0
      fraction = (half_width / pairs_eff).clamp(0.0, 1.0)
      m = slopes.size
      lo_idx = ((0.5 - fraction / 2.0) * (m - 1)).floor.to_i.clamp(0, m - 1)
      hi_idx = ((0.5 + fraction / 2.0) * (m - 1)).ceil.to_i.clamp(0, m - 1)
      noise = Util.mad(residuals) * MAD_TO_SIGMA
      Fit.new(slope, slopes[lo_idx], slopes[hi_idx], intercept, t0, n, n_eff, noise)
    end

    private def pair_slopes(ts : Array(Float64), vs : Array(Float64)) : Array(Float64)
      n = ts.size
      total = n.to_i64 * (n - 1) // 2
      slopes = [] of Float64
      if total <= MAX_PAIRS
        (0...n).each do |i|
          ((i + 1)...n).each do |j|
            dt = ts[j] - ts[i]
            slopes << (vs[j] - vs[i]) / dt if dt > 0.0
          end
        end
      else
        rng = Random::PCG32.new(PAIR_SEED)
        MAX_PAIRS.times do
          i = rng.rand(n)
          j = rng.rand(n)
          next if i == j
          i, j = j, i if i > j
          dt = ts[j] - ts[i]
          slopes << (vs[j] - vs[i]) / dt if dt > 0.0
        end
      end
      slopes
    end

    private def lag1_autocorrelation(residuals : Array(Float64)) : Float64
      return 0.0 if residuals.size < 3
      denom = residuals.sum(0.0) { |x| x * x }
      return 0.0 if denom <= 0.0
      numer = 0.0
      (1...residuals.size).each { |i| numer += residuals[i] * residuals[i - 1] }
      (numer / denom).clamp(0.0, MAX_AUTOCORRELATION)
    end
  end

  class Loader
    getter total = 0
    getter bad = 0
    getter examples = [] of String
    getter series = {} of String => Array(Sample)
    getter max_ts = 0.0

    def load(io : IO) : Nil
      io.each_line do |raw|
        line = raw.strip
        next if line.empty? || line.starts_with?('#')
        @total += 1
        parsed = parse_line(line)
        if parsed
          key, sample = parsed
          (@series[key] ||= [] of Sample) << sample
          @max_ts = sample.ts if sample.ts > @max_ts
        else
          @bad += 1
          @examples << line[0, 160] if @examples.size < BAD_EXAMPLE_LIMIT
        end
      end
    end

    def bad_fraction : Float64
      @total == 0 ? 0.0 : @bad.to_f64 / @total
    end

    private def parse_line(line : String) : Tuple(String, Sample)?
      obj = JSON.parse(line).as_h?
      return nil unless obj
      key = series_key(obj)
      return nil unless key
      ts = parse_ts(obj["ts"]?)
      return nil unless ts
      used = Util.num(obj["used_bytes"]?)
      avail = Util.num(obj["avail_bytes"]?)
      size = Util.num(obj["size_bytes"]?)
      space = resolve(used, avail, size)
      return nil unless space
      used_eff, capacity, source = space
      inode_used = Util.num(obj["inodes_used"]?)
      inode_total = Util.num(obj["inodes_total"]?)
      inode_free = Util.num(obj["inodes_free"]?)
      inode_capacity = inode_total || (inode_used && inode_free ? inode_used + inode_free : nil)
      if inode_used && inode_capacity && (inode_used < 0.0 || inode_capacity <= 0.0 || inode_used > inode_capacity * 1.001)
        inode_used = nil
        inode_capacity = nil
      end
      {key, Sample.new(ts, used_eff, capacity, source, inode_used, inode_capacity)}
    rescue JSON::ParseException | OverflowError
      nil
    end

    private def resolve(used : Float64?, avail : Float64?, size : Float64?) : Tuple(Float64, Float64, String)?
      result = if used && avail
                 {used, used + avail, "used+avail"}
               elsif used && size
                 {used, size, "size"}
               elsif size && avail
                 {size - avail, size, "size-avail"}
               else
                 nil
               end
      return nil unless result
      u, c, _ = result
      return nil if u < 0.0 || c <= 0.0 || u > c * 1.001
      result
    end

    private def series_key(obj : Hash(String, JSON::Any)) : String?
      if s = obj["series"]?.try(&.as_s?)
        return s.strip.empty? ? nil : s.strip
      end
      host = obj["host"]?.try(&.as_s?) || obj["instance"]?.try(&.as_s?)
      mount = obj["mount"]?.try(&.as_s?) || obj["mountpoint"]?.try(&.as_s?)
      return nil unless host || mount
      [host, mount].compact.join(":")
    end

    private def parse_ts(any : JSON::Any?) : Float64?
      return nil unless any
      raw = any.raw
      case raw
      when Int64, Float64
        normalize_epoch(raw.to_f64)
      when String
        if numeric = raw.strip.to_f64?
          normalize_epoch(numeric)
        else
          normalize_epoch(Time.parse_rfc3339(raw.strip).to_unix_f)
        end
      else
        nil
      end
    rescue Time::Format::Error | ArgumentError
      nil
    end

    private def normalize_epoch(t : Float64) : Float64?
      t = t / 1000.0 if t > MS_EPOCH_THRESHOLD
      t.finite? && t > 0.0 ? t : nil
    end
  end

  class ResourceForecast
    property resource : String
    property status : String = "ok"
    property regime : String = "linear"
    property used : Float64 = 0.0
    property capacity : Float64 = 0.0
    property target : Float64 = 0.0
    property rate_per_hour : Float64? = nil
    property rate_low_per_hour : Float64? = nil
    property rate_high_per_hour : Float64? = nil
    property eta_seconds : Float64? = nil
    property eta_earliest_seconds : Float64? = nil
    property eta_latest_seconds : Float64? = nil
    property resets : Int32 = 0
    property glitches : Int32 = 0
    property cycle_seconds : Float64? = nil
    property points : Int32 = 0
    property span_seconds : Float64 = 0.0
    property last_ts : Float64 = 0.0
    property stale : Bool = false
    property notes = [] of String

    def initialize(@resource : String)
    end

    def used_fraction : Float64
      capacity > 0.0 ? used / capacity : 0.0
    end

    def alert_eta(alert_on : String) : Float64?
      alert_on == "earliest" ? (eta_earliest_seconds || eta_seconds) : eta_seconds
    end

    def sort_key(alert_on : String) : Float64
      rank = STATUS_ORDER[status]? || 9
      eta = alert_eta(alert_on) || MAX_REPORTED_SECONDS
      rank * 1.0e12 + Math.min(eta, MAX_REPORTED_SECONDS)
    end
  end

  class SeriesForecast
    getter key : String
    getter resources : Array(ResourceForecast)

    def initialize(@key : String, @resources : Array(ResourceForecast))
    end

    def sort_key(alert_on : String) : Float64
      resources.min_of(&.sort_key(alert_on))
    end
  end

  class Analyzer
    def initialize(@config : Config, @now : Float64)
    end

    def analyze(key : String, samples : Array(Sample)) : SeriesForecast
      clean = dedupe(samples)
      results = [] of ResourceForecast
      ts = clean.map(&.ts)
      bytes_fc = forecast("bytes", ts, clean.map(&.used), clean.last.capacity)
      note_capacity(bytes_fc, clean)
      results << bytes_fc

      inode_samples = clean.select { |s| s.inodes_used && s.inodes_capacity }
      if inode_samples.size >= @config.min_points
        its = inode_samples.map(&.ts)
        ivs = inode_samples.map { |s| s.inodes_used || 0.0 }
        icap = inode_samples.last.inodes_capacity || 0.0
        results << forecast("inodes", its, ivs, icap) if icap > 0.0
      end
      SeriesForecast.new(key, results)
    end

    private def dedupe(samples : Array(Sample)) : Array(Sample)
      indexed = samples.map_with_index { |s, i| {s, i} }
      indexed.sort! do |a, b|
        if a[0].ts < b[0].ts
          -1
        elsif a[0].ts > b[0].ts
          1
        else
          a[1] <=> b[1]
        end
      end
      result = [] of Sample
      indexed.each do |(s, _)|
        if !result.empty? && result.last.ts == s.ts
          result[-1] = s
        else
          result << s
        end
      end
      result
    end

    private def note_capacity(fc : ResourceForecast, clean : Array(Sample)) : Nil
      first = clean.first.capacity
      last = clean.last.capacity
      if (last - first).abs > CAPACITY_CHANGE_FRACTION * last
        fc.notes << "capacity changed from #{Fmt.amount("bytes", first)} to #{Fmt.amount("bytes", last)} in the window, forecasting against the latest value"
      end
      if clean.last.capacity_source == "size"
        fc.notes << "capacity is size_bytes, send avail_bytes too so root reserved blocks are counted"
      end
    end

    private def forecast(resource : String, raw_ts : Array(Float64), raw_vs : Array(Float64), capacity : Float64) : ResourceForecast
      fc = ResourceForecast.new(resource)
      fc.capacity = capacity
      fc.target = capacity * @config.full_at
      fc.used = raw_vs.last
      fc.last_ts = raw_ts.last
      fc.points = raw_ts.size
      fc.span_seconds = raw_ts.last - raw_ts.first
      age = Math.max(0.0, @now - raw_ts.last)
      if age > @config.stale_minutes * 60.0
        fc.stale = true
        fc.notes << "last sample is #{Fmt.duration(age)} old, ETAs are counted from now"
      end

      if fc.used >= fc.target
        fc.status = "full"
        fc.eta_seconds = 0.0
        fc.eta_earliest_seconds = 0.0
        fc.notes << "already at #{Fmt.percent(fc.used_fraction)} of capacity"
        return fc
      end

      if raw_ts.size < @config.min_points || fc.span_seconds < @config.min_span_hours * 3600.0
        fc.status = "insufficient_data"
        fc.regime = "none"
        fc.notes << "need #{@config.min_points} points over #{@config.min_span_hours}h, have #{raw_ts.size} over #{Fmt.duration(fc.span_seconds)}"
        return fc
      end

      threshold = release_threshold(raw_vs, capacity)
      ts, vs, glitches = drop_glitches(raw_ts, raw_vs, threshold)
      fc.glitches = glitches
      fc.notes << "ignored #{glitches} sample(s) that jumped and came straight back, likely a failed scrape or unmounted volume" if glitches > 0
      note_gaps(fc, ts)

      resets = find_resets(vs, threshold)
      fc.resets = resets.size
      segments = segments_for(vs.size, resets)
      current = segments.last
      cur_ts = ts[current[0]...current[1]]
      cur_vs = vs[current[0]...current[1]]

      chosen = nil.as(Fit?)
      segment_fit = nil.as(Fit?)
      if cur_ts.size >= MIN_SEGMENT_POINTS
        segment_fit = TheilSen.fit(cur_ts, cur_vs)
        chosen = segment_fit
      end
      if chosen.nil?
        chosen = pooled_fit(ts, vs, segments)
        if chosen
          fc.regime = "pooled"
          fc.notes << "current cycle has #{cur_ts.size} point(s), using the median growth of earlier cycles"
        end
      end
      if chosen.nil?
        fc.status = "insufficient_data"
        fc.regime = "none"
        fc.notes << "not enough points since the last release to fit a trend"
        return fc
      end

      if segment_fit
        accelerated = acceleration(cur_ts, cur_vs, segment_fit)
        if accelerated
          chosen = accelerated
          fc.regime = "accelerating"
          fc.notes << "growth over the latest #{(@config.recent_fraction * 100).round.to_i}% of the window is #{Fmt.rate(resource, accelerated.slope * 3600.0)} against #{Fmt.rate(resource, segment_fit.slope * 3600.0)} before, forecasting from the recent rate"
        end
      end

      level = Math.max(vs.last, chosen.value_at(ts.last))
      remaining = fc.target - level
      fc.rate_per_hour = chosen.slope * 3600.0
      fc.rate_low_per_hour = chosen.low * 3600.0
      fc.rate_high_per_hour = chosen.high * 3600.0
      if fc.regime == "linear"
        fc.regime = if chosen.high <= 0.0
                      "shrinking"
                    elsif chosen.low <= 0.0
                      "flat"
                    else
                      "linear"
                    end
      end

      if remaining <= 0.0
        fc.status = "full"
        fc.eta_seconds = 0.0
        fc.eta_earliest_seconds = 0.0
        fc.notes << "trend line has already crossed the #{Fmt.percent(@config.full_at)} target"
        return fc
      end

      eta = chosen.slope > 0.0 ? remaining / chosen.slope : nil
      earliest = chosen.high > 0.0 ? remaining / chosen.high : nil
      latest = chosen.low > 0.0 ? remaining / chosen.low : nil

      if resets.size >= MIN_CYCLES_FOR_SAWTOOTH && fc.regime != "accelerating"
        eta, earliest, latest = sawtooth(fc, ts, vs, resets, level, chosen, eta, earliest, latest)
      end

      fc.eta_seconds = from_now(eta, age)
      fc.eta_earliest_seconds = from_now(earliest, age)
      fc.eta_latest_seconds = from_now(latest, age)
      fc.status = severity(fc.alert_eta(@config.alert_on))
      if fc.status == "ok" && fc.regime == "flat" && earliest
        fc.notes << "trend is not significant, worst case is full in #{Fmt.duration(fc.eta_earliest_seconds)}"
      end
      fc
    end

    private def from_now(eta : Float64?, age : Float64) : Float64?
      return nil if eta.nil?
      Math.min(Math.max(0.0, eta - age), MAX_REPORTED_SECONDS)
    end

    private def severity(eta : Float64?) : String
      return "ok" if eta.nil?
      if eta <= @config.crit_hours * 3600.0
        "critical"
      elsif eta <= @config.warn_hours * 3600.0
        "warning"
      else
        "ok"
      end
    end

    private def release_threshold(vs : Array(Float64), capacity : Float64) : Float64
      diffs = (1...vs.size).map { |i| vs[i] - vs[i - 1] }
      sigma = Util.mad(diffs) * MAD_TO_SIGMA
      Math.max(@config.reset_fraction * capacity, @config.reset_noise_sigmas * sigma)
    end

    private def drop_glitches(ts : Array(Float64), vs : Array(Float64), threshold : Float64) : Tuple(Array(Float64), Array(Float64), Int32)
      keep = Array(Bool).new(vs.size, true)
      i = 1
      while i < vs.size
        base = vs[i - 1]
        if (vs[i] - base).abs >= threshold
          back = -1
          limit = Math.min(vs.size - 1, i + GLITCH_RUN)
          j = i + 1
          while j <= limit
            if (vs[j] - base).abs < threshold / 2.0
              back = j
              break
            end
            j += 1
          end
          if back > 0
            (i...back).each { |k| keep[k] = false }
            i = back + 1
            next
          end
        end
        i += 1
      end
      kept_ts = [] of Float64
      kept_vs = [] of Float64
      vs.each_index do |k|
        next unless keep[k]
        kept_ts << ts[k]
        kept_vs << vs[k]
      end
      {kept_ts, kept_vs, keep.count(false)}
    end

    private def find_resets(vs : Array(Float64), threshold : Float64) : Array(Int32)
      resets = [] of Int32
      (1...vs.size).each do |i|
        next unless vs[i - 1] - vs[i] >= threshold
        if !resets.empty? && resets.last == i - 1
          resets[-1] = i
        else
          resets << i
        end
      end
      resets
    end

    private def segments_for(n : Int32, resets : Array(Int32)) : Array(Tuple(Int32, Int32))
      bounds = [0] + resets + [n]
      (0...(bounds.size - 1)).map { |k| {bounds[k], bounds[k + 1]} }
    end

    private def note_gaps(fc : ResourceForecast, ts : Array(Float64)) : Nil
      return if ts.size < 3
      intervals = (1...ts.size).map { |i| ts[i] - ts[i - 1] }
      med = Util.median(intervals)
      return if med <= 0.0
      cutoff = GAP_FACTOR * med
      gaps = intervals.count { |d| d > cutoff }
      missing = intervals.sum(0.0) { |d| d > cutoff ? d : 0.0 }
      span = ts.last - ts.first
      if gaps > 0 && span > 0.0 && missing / span > GAP_NOTE_FRACTION
        fc.notes << "#{gaps} gap(s) longer than #{GAP_FACTOR.to_i}x the #{Fmt.duration(med)} scrape interval cover #{Fmt.percent(missing / span)} of the window"
      end
    end

    private def pooled_fit(ts : Array(Float64), vs : Array(Float64), segments : Array(Tuple(Int32, Int32))) : Fit?
      fits = [] of Fit
      segments[0...-1].each do |(start, stop)|
        next if stop - start < MIN_SEGMENT_POINTS
        if f = TheilSen.fit(ts[start...stop], vs[start...stop])
          fits << f
        end
      end
      return nil if fits.empty?
      slope = Util.median(fits.map(&.slope))
      low = Util.median(fits.map(&.low))
      high = Util.median(fits.map(&.high))
      n = fits.sum(&.n)
      n_eff = fits.sum(0.0, &.n_eff)
      noise = Util.median(fits.map(&.noise))
      Fit.new(slope, low, high, vs.last, ts.last, n, n_eff, noise)
    end

    private def acceleration(cur_ts : Array(Float64), cur_vs : Array(Float64), whole : Fit) : Fit?
      span = cur_ts.last - cur_ts.first
      return nil if span <= 0.0
      cutoff = cur_ts.last - span * @config.recent_fraction
      start = cur_ts.index { |t| t >= cutoff } || 0
      start = Math.min(start, cur_ts.size - MIN_SEGMENT_POINTS)
      return nil if start <= 0
      recent = TheilSen.fit(cur_ts[start..], cur_vs[start..])
      return nil unless recent
      return nil unless recent.slope > 0.0 && recent.low > whole.high
      return nil unless recent.slope > @config.accel_ratio * Math.max(whole.slope, 0.0)
      recent
    end

    private def sawtooth(fc : ResourceForecast, ts : Array(Float64), vs : Array(Float64), resets : Array(Int32),
                         level : Float64, chosen : Fit, eta : Float64?, earliest : Float64?,
                         latest : Float64?) : Tuple(Float64?, Float64?, Float64?)
      reset_times = resets.map { |i| ts[i] }
      intervals = (1...reset_times.size).map { |k| reset_times[k] - reset_times[k - 1] }
      cycle = Util.median(intervals)
      fc.cycle_seconds = cycle
      since_release = ts.last - reset_times.last

      if since_release > OVERDUE_CYCLE_FACTOR * cycle
        fc.regime = "overdue_release"
        fc.notes << "no release for #{Fmt.duration(since_release)}, the usual cycle is #{Fmt.duration(cycle)}. Rotation, compaction or cleanup may have stopped, so the cycle is ignored"
        return triple(eta, earliest, latest)
      end

      fc.regime = "sawtooth"
      next_release = Math.max(0.0, cycle - since_release)
      if eta && eta < next_release
        fc.notes << "fills before the next expected release in #{Fmt.duration(next_release)}"
        return triple(eta, earliest, latest)
      end

      in_cycle_earliest = earliest && earliest < next_release ? earliest : nil
      projected_peak = level + Math.max(chosen.slope, 0.0) * next_release
      fc.notes << "#{resets.size} releases with a #{Fmt.duration(cycle)} cycle, next expected in #{Fmt.duration(next_release)} at a peak near #{Fmt.percent(projected_peak / fc.capacity)}"

      peak_ts = [] of Float64
      peak_vs = [] of Float64
      trough_ts = [] of Float64
      trough_vs = [] of Float64
      start = 0
      resets.each do |r|
        best = start
        (start...r).each { |k| best = k if vs[k] > vs[best] }
        peak_ts << ts[best]
        peak_vs << vs[best]
        trough_ts << ts[r]
        trough_vs << vs[r]
        start = r
      end

      if trough_vs.size >= 3
        if floor = TheilSen.fit(trough_ts, trough_vs)
          if floor.significant_growth?
            fc.notes << "the floor after each release rises #{Fmt.amount(fc.resource, floor.slope * 86_400.0)} per day, something is not being cleaned up"
          end
        end
      end

      peak_slope = 0.0
      peak_high = 0.0
      peak_low = 0.0
      peak_anchor = projected_peak
      if peak_vs.size >= 3
        if pf = TheilSen.fit(peak_ts, peak_vs)
          peak_slope = pf.slope
          peak_high = pf.high
          peak_low = pf.low
          peak_anchor = Math.max(projected_peak, pf.value_at(ts.last + next_release))
        end
      else
        dt = peak_ts[1] - peak_ts[0]
        if dt > 0.0
          peak_slope = (peak_vs[1] - peak_vs[0]) / dt
          peak_high = peak_slope
          peak_low = peak_slope
          fc.notes << "only two peaks seen, the long term trend is a two point estimate"
        end
      end

      long_remaining = fc.target - peak_anchor
      if long_remaining <= 0.0
        fc.notes << "the next peak is projected to reach the #{Fmt.percent(@config.full_at)} target"
        return triple(next_release, Math.min(next_release, in_cycle_earliest || next_release), next_release)
      end

      if peak_slope <= 0.0
        fc.notes << "peaks are not trending up, the cycle is stable"
        return triple(nil, in_cycle_earliest, nil)
      end

      fc.regime = "sawtooth_creep"
      long_eta = next_release + long_remaining / peak_slope
      long_earliest = peak_high > 0.0 ? next_release + long_remaining / peak_high : nil
      long_latest = peak_low > 0.0 ? next_release + long_remaining / peak_low : nil
      fc.notes << "peaks climb #{Fmt.amount(fc.resource, peak_slope * 86_400.0)} per day"
      candidates = [in_cycle_earliest, long_earliest].compact
      triple(long_eta, candidates.empty? ? nil : candidates.min, long_latest)
    end

    private def triple(a : Float64?, b : Float64?, c : Float64?) : Tuple(Float64?, Float64?, Float64?)
      {a, b, c}
    end
  end

  module Render
    extend self

    def table(io : IO, forecasts : Array(SeriesForecast), config : Config) : Nil
      rows = [] of Array(String)
      notes = [] of Tuple(Int32, Array(String))
      forecasts.each do |sf|
        sf.resources.each do |r|
          rows << [
            sf.key + (r.stale ? " *" : ""),
            r.resource,
            r.status,
            "#{Fmt.percent(r.used_fraction)} of #{Fmt.amount(r.resource, r.capacity)}",
            Fmt.rate(r.resource, r.rate_per_hour),
            Fmt.duration(r.eta_seconds),
            Fmt.duration(r.eta_earliest_seconds),
            r.regime,
          ]
          notes << {rows.size - 1, r.notes}
        end
      end
      header = ["SERIES", "RES", "STATUS", "USED", "RATE", "ETA", "EARLIEST", "REGIME"]
      widths = header.map_with_index do |h, c|
        rows.reduce(h.size) { |w, row| Math.max(w, row[c].size) }
      end
      io.puts header.map_with_index { |h, c| h.ljust(widths[c]) }.join("  ").rstrip
      rows.each_with_index do |row, idx|
        io.puts row.map_with_index { |cell, c| cell.ljust(widths[c]) }.join("  ").rstrip
        notes[idx][1].each { |n| io.puts "    - #{n}" }
      end
      if forecasts.any? { |sf| sf.resources.any?(&.stale) }
        io.puts
        io.puts "* stale series, last sample older than #{config.stale_minutes} minutes"
      end
    end

    def json(io : IO, forecasts : Array(SeriesForecast), config : Config, now : Float64, loader : Loader) : Nil
      JSON.build(io, indent: 2) do |json|
        json.object do
          json.field "version", VERSION
          json.field "now", now
          json.field "full_at", config.full_at
          json.field "alert_on", config.alert_on
          json.field "lines", loader.total
          json.field "bad_lines", loader.bad
          json.field "series" do
            json.array do
              forecasts.each do |sf|
                json.object do
                  json.field "series", sf.key
                  json.field "resources" do
                    json.array do
                      sf.resources.each { |r| resource(json, r) }
                    end
                  end
                end
              end
            end
          end
        end
      end
      io.puts
    end

    private def resource(json : JSON::Builder, r : ResourceForecast) : Nil
      json.object do
        json.field "resource", r.resource
        json.field "status", r.status
        json.field "regime", r.regime
        json.field "stale", r.stale
        json.field "used", r.used
        json.field "capacity", r.capacity
        json.field "target", r.target
        json.field "used_fraction", r.used_fraction.round(5)
        json.field "rate_per_hour", r.rate_per_hour.try(&.round(3))
        json.field "rate_low_per_hour", r.rate_low_per_hour.try(&.round(3))
        json.field "rate_high_per_hour", r.rate_high_per_hour.try(&.round(3))
        json.field "eta_seconds", r.eta_seconds.try(&.round(0))
        json.field "eta_earliest_seconds", r.eta_earliest_seconds.try(&.round(0))
        json.field "eta_latest_seconds", r.eta_latest_seconds.try(&.round(0))
        json.field "resets", r.resets
        json.field "glitches_ignored", r.glitches
        json.field "cycle_seconds", r.cycle_seconds.try(&.round(0))
        json.field "points", r.points
        json.field "span_seconds", r.span_seconds.round(0)
        json.field "last_ts", r.last_ts
        json.field "notes", r.notes
      end
    end
  end

  def self.float_arg(value : String, flag : String) : Float64
    parsed = value.strip.to_f64?
    raise ArgumentError.new("#{flag} expects a number, got #{value.inspect}") unless parsed && parsed.finite?
    parsed
  end

  def self.int_arg(value : String, flag : String) : Int32
    value.strip.to_i32? || raise ArgumentError.new("#{flag} expects an integer, got #{value.inspect}")
  end

  def self.time_arg(value : String) : Float64
    if numeric = value.strip.to_f64?
      return numeric > MS_EPOCH_THRESHOLD ? numeric / 1000.0 : numeric
    end
    Time.parse_rfc3339(value.strip).to_unix_f
  rescue Time::Format::Error
    raise ArgumentError.new("--now expects latest, unix seconds or RFC 3339, got #{value.inspect}")
  end

  def self.build_parser(config : Config, help : Pointer(Bool)) : OptionParser
    OptionParser.new do |p|
      p.banner = "Usage: disk_fill_eta_forecaster [options] [samples.jsonl | -]\n\nForecasts when disks and inode tables fill, from JSONL usage samples.\n"
      p.on("--full-at FRACTION", "Treat this fraction of capacity as full (default 1.0)") { |v| config.full_at = float_arg(v, "--full-at") }
      p.on("--warn-hours HOURS", "Warning when the ETA is within this many hours (default 72)") { |v| config.warn_hours = float_arg(v, "--warn-hours") }
      p.on("--crit-hours HOURS", "Critical when the ETA is within this many hours (default 12)") { |v| config.crit_hours = float_arg(v, "--crit-hours") }
      p.on("--alert-on MODE", "point or earliest: which ETA drives status (default point)") { |v| config.alert_on = v.strip }
      p.on("--min-points N", "Minimum samples per series (default 12)") { |v| config.min_points = int_arg(v, "--min-points") }
      p.on("--min-span-hours HOURS", "Minimum history per series (default 2)") { |v| config.min_span_hours = float_arg(v, "--min-span-hours") }
      p.on("--reset-fraction FRACTION", "Smallest drop, as a fraction of capacity, that counts as a release (default 0.02)") { |v| config.reset_fraction = float_arg(v, "--reset-fraction") }
      p.on("--reset-sigmas K", "A release must also exceed K robust sigmas of step noise (default 6)") { |v| config.reset_noise_sigmas = float_arg(v, "--reset-sigmas") }
      p.on("--recent-fraction FRACTION", "Tail of the current cycle checked for acceleration (default 0.25)") { |v| config.recent_fraction = float_arg(v, "--recent-fraction") }
      p.on("--accel-ratio RATIO", "Recent rate must beat the cycle rate by this factor (default 1.5)") { |v| config.accel_ratio = float_arg(v, "--accel-ratio") }
      p.on("--stale-minutes MINUTES", "Flag series whose last sample is older than this (default 30)") { |v| config.stale_minutes = float_arg(v, "--stale-minutes") }
      p.on("--max-bad-fraction FRACTION", "Abort when more than this fraction of lines is unreadable (default 0.05)") { |v| config.max_bad_fraction = float_arg(v, "--max-bad-fraction") }
      p.on("--now TIME", "Reference time: latest, unix seconds or RFC 3339 (default wall clock)") do |v|
        if v.strip == "latest"
          config.now_latest = true
        else
          config.now = time_arg(v)
        end
      end
      p.on("--format FORMAT", "table or json (default table)") { |v| config.format = v.strip }
      p.on("--fail-on LEVEL", "Exit 1 when any series is at this level or worse: none, warning, critical") { |v| config.fail_on = v.strip }
      p.on("--version", "Print the version") { config.format = "version" }
      p.on("-h", "--help", "Show this help") { help.value = true }
      p.unknown_args do |before, after|
        positional = before + after
        raise ArgumentError.new("expected at most one input file, got #{positional.size}") if positional.size > 1
        config.input = positional.first unless positional.empty?
      end
      p.invalid_option { |flag| raise ArgumentError.new("unknown option #{flag}") }
      p.missing_option { |flag| raise ArgumentError.new("missing value for #{flag}") }
    end
  end

  def self.run(argv : Array(String), stdin : IO = STDIN, stdout : IO = STDOUT, stderr : IO = STDERR) : Int32
    config = Config.new
    help = false
    parser = build_parser(config, pointerof(help))
    begin
      parser.parse(argv.dup)
      if config.format == "version"
        stdout.puts VERSION
        return EXIT_OK
      end
      if help
        stdout.puts parser
        return EXIT_OK
      end
      config.validate!
    rescue ex : ArgumentError
      stderr.puts "error: #{ex.message}"
      stderr.puts parser
      return EXIT_USAGE
    end

    loader = Loader.new
    begin
      if config.input == "-"
        loader.load(stdin)
      else
        File.open(config.input) { |f| loader.load(f) }
      end
    rescue ex : IO::Error
      stderr.puts "error: cannot read #{config.input}: #{ex.message}"
      return EXIT_BAD_INPUT
    end

    if loader.series.empty?
      stderr.puts "error: no usable samples in #{loader.total} line(s)"
      loader.examples.each { |e| stderr.puts "  bad: #{e}" }
      return EXIT_BAD_INPUT
    end
    if loader.bad_fraction > config.max_bad_fraction
      stderr.puts "error: #{loader.bad} of #{loader.total} lines unreadable, above --max-bad-fraction #{config.max_bad_fraction}"
      loader.examples.each { |e| stderr.puts "  bad: #{e}" }
      return EXIT_BAD_INPUT
    end
    stderr.puts "warning: skipped #{loader.bad} unreadable line(s)" if loader.bad > 0

    now = config.now || (config.now_latest ? loader.max_ts : Time.utc.to_unix_f)
    analyzer = Analyzer.new(config, now)
    forecasts = loader.series.keys.sort.map { |key| analyzer.analyze(key, loader.series[key]) }
    forecasts.sort! do |a, b|
      ka = a.sort_key(config.alert_on)
      kb = b.sort_key(config.alert_on)
      if ka < kb
        -1
      elsif ka > kb
        1
      else
        a.key <=> b.key
      end
    end

    if config.format == "json"
      Render.json(stdout, forecasts, config, now, loader)
    else
      Render.table(stdout, forecasts, config)
    end

    limit = case config.fail_on
            when "critical" then STATUS_ORDER["critical"]
            when "warning"  then STATUS_ORDER["warning"]
            else                 -1
            end
    breached = forecasts.any? do |sf|
      sf.resources.any? { |r| (STATUS_ORDER[r.status]? || 9) <= limit }
    end
    breached ? EXIT_RISK : EXIT_OK
  end
end

exit DiskFillEtaForecaster.run(ARGV)
