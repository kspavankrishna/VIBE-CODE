(ns hpa-behavior-simulator
  "Closed loop simulator for the Kubernetes HorizontalPodAutoscaler v2.

  Replays the real controller decision path (replica calculator, pod grouping,
  missing and unready pod handling, stabilization windows, scaling policies and
  the legacy path for HPAs without a behavior block) against a traffic scenario
  with pod startup delay, metric lag and seeded metric noise. Reports flaps,
  saturation, pod hours and the reason behind every decision, and can gate CI.
  Pure Clojure core, no dependencies."
  (:require [clojure.edn :as edn]
            [clojure.string :as str]
            [clojure.walk :as walk])
  (:import (java.math BigDecimal RoundingMode)))

;; ---------------------------------------------------------------------------
;; Defaults that mirror kube-controller-manager and the autoscaling/v2 API
;; ---------------------------------------------------------------------------

(def default-controller
  "Controller manager flags, in seconds unless named otherwise."
  {:sync-period-seconds 15                ; --horizontal-pod-autoscaler-sync-period
   :tolerance 0.1                         ; --horizontal-pod-autoscaler-tolerance
   :downscale-stabilization-seconds 300   ; --horizontal-pod-autoscaler-downscale-stabilization
   :cpu-initialization-seconds 300        ; --horizontal-pod-autoscaler-cpu-initialization-period
   :initial-readiness-delay-seconds 30    ; --horizontal-pod-autoscaler-initial-readiness-delay
   :metric-window-seconds 30})            ; metrics-server resolution window

(def default-scale-up
  {:window 0
   :select :max
   :policies [{:type :pods :value 4 :period 15}
              {:type :percent :value 100 :period 15}]
   :tolerance nil})

(def default-scale-down-policies [{:type :percent :value 100 :period 15}])

(def default-cpu-utilization 80)

(def legacy-scale-up-factor 2.0)
(def legacy-scale-up-minimum 4.0)

(def max-policy-period 1800)
(def max-stabilization-window 3600)

(def default-scenario
  {:duration-seconds 3600
   :initial-replicas 1
   :seed 1
   :metric-noise 0.0
   :metric-lag-seconds 0
   :flap-window-seconds 600
   :controller {}
   :pod {:pending-seconds 10
         :ready-seconds 30
         :metric-delay-seconds 15
         :requests {}
         :startup {}}})

;; ---------------------------------------------------------------------------
;; Kubernetes quantities. Everything internal is an integer milli value, which
;; is what the metrics client and the replica calculator work in.
;; ---------------------------------------------------------------------------

(def ^:private quantity-re
  #"^([+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?)(Ki|Mi|Gi|Ti|Pi|Ei|n|u|m|k|M|G|T|P|E)?$")

(def ^:private suffix-scale
  {nil 1M "n" 0.000000001M "u" 0.000001M "m" 0.001M
   "k" 1000M "M" 1000000M "G" 1000000000M "T" 1000000000000M
   "P" 1000000000000000M "E" 1000000000000000000M
   "Ki" 1024M "Mi" 1048576M "Gi" 1073741824M "Ti" 1099511627776M
   "Pi" 1125899906842624M "Ei" 1152921504606846976M})

(defn- big->milli [^BigDecimal b]
  (-> b (.multiply 1000M) (.setScale 0 RoundingMode/CEILING) .longValueExact))

(defn parse-quantity-milli
  "Parses a number or a Kubernetes quantity string (\"500m\", \"1.5\", \"2Gi\")
  into a milli value, rounding up like resource.Quantity.MilliValue."
  [x]
  (cond
    (integer? x) (* 1000 (long x))
    (number? x) (big->milli (bigdec x))
    (string? x) (let [[_ n suf] (re-matches quantity-re (str/trim x))]
                  (when-not n
                    (throw (ex-info (str "not a Kubernetes quantity: " (pr-str x)) {:value x})))
                  (big->milli (.multiply (BigDecimal. ^String n) ^BigDecimal (suffix-scale suf))))
    :else (throw (ex-info (str "not a Kubernetes quantity: " (pr-str x)) {:value x}))))

;; ---------------------------------------------------------------------------
;; Strict JSON reader so `kubectl get hpa NAME -o json` can be fed directly.
;; ---------------------------------------------------------------------------

(def ^:private json-number-re #"-?(?:0|[1-9]\d*)(\.\d+)?([eE][+-]?\d+)?")

(defn parse-json
  "Parses one JSON document. Object keys stay strings. Throws ex-info with the
  byte offset on any syntax error, including trailing garbage."
  [^String s]
  (let [n (.length s)
        i (volatile! 0)
        fail (fn [msg] (throw (ex-info (str "invalid JSON at offset " @i ": " msg) {:offset @i})))
        ch (fn [] (when (< @i n) (.charAt s (int @i))))
        skip-ws (fn [] (while (and (< @i n) (#{\space \tab \newline \return} (.charAt s (int @i))))
                         (vswap! i inc)))
        literal (fn [^String lit v]
                  (if (.startsWith s lit (int @i))
                    (do (vswap! i + (.length lit)) v)
                    (fail (str "expected " lit))))]
    (letfn [(string []
              (vswap! i inc)
              (let [sb (StringBuilder.)]
                (loop []
                  (let [c (ch)]
                    (cond
                      (nil? c) (fail "unterminated string")
                      (= c \") (do (vswap! i inc) (str sb))
                      (= c \\)
                      (let [e (do (vswap! i inc) (ch))]
                        (vswap! i inc)
                        (case e
                          \" (.append sb \") \\ (.append sb \\) \/ (.append sb \/)
                          \b (.append sb \backspace) \f (.append sb \formfeed)
                          \n (.append sb \newline) \r (.append sb \return) \t (.append sb \tab)
                          \u (let [end (+ @i 4)]
                               (when (> end n) (fail "short unicode escape"))
                               (let [hex (subs s @i end)]
                                 (when-not (re-matches #"[0-9a-fA-F]{4}" hex) (fail "bad unicode escape"))
                                 (.append sb (char (Integer/parseInt hex 16)))
                                 (vreset! i end)))
                          (fail "bad escape"))
                        (recur))
                      (< (int c) 0x20) (fail "control character in string")
                      :else (do (.append sb c) (vswap! i inc) (recur)))))))
            (number []
              (let [m (re-matcher json-number-re s)]
                (.region m (int @i) (int n))
                (when-not (.lookingAt m) (fail "bad number"))
                (let [txt (.group m)]
                  (vswap! i + (count txt))
                  (if (or (.group m 1) (.group m 2))
                    (Double/parseDouble txt)
                    (let [b (bigint txt)]
                      (if (<= Long/MIN_VALUE b Long/MAX_VALUE) (long b) b))))))
            (array []
              (vswap! i inc)
              (skip-ws)
              (if (= (ch) \])
                (do (vswap! i inc) [])
                (loop [acc (transient [])]
                  (let [acc (conj! acc (value))]
                    (skip-ws)
                    (case (ch)
                      \, (do (vswap! i inc) (recur acc))
                      \] (do (vswap! i inc) (persistent! acc))
                      (fail "expected , or ]"))))))
            (object []
              (vswap! i inc)
              (skip-ws)
              (if (= (ch) \})
                (do (vswap! i inc) {})
                (loop [acc (transient {})]
                  (skip-ws)
                  (when-not (= (ch) \") (fail "expected string key"))
                  (let [k (string)]
                    (skip-ws)
                    (when-not (= (ch) \:) (fail "expected :"))
                    (vswap! i inc)
                    (let [acc (assoc! acc k (value))]
                      (skip-ws)
                      (case (ch)
                        \, (do (vswap! i inc) (recur acc))
                        \} (do (vswap! i inc) (persistent! acc))
                        (fail "expected , or }")))))))
            (value []
              (skip-ws)
              (let [c (ch)]
                (cond
                  (nil? c) (fail "unexpected end of input")
                  (= c \{) (object)
                  (= c \[) (array)
                  (= c \") (string)
                  (= c \t) (literal "true" true)
                  (= c \f) (literal "false" false)
                  (= c \n) (literal "null" nil)
                  (or (= c \-) (Character/isDigit (char c))) (number)
                  :else (fail (str "unexpected character " (pr-str c))))))]
      (let [v (value)]
        (skip-ws)
        (when (< @i n) (fail "trailing data after document"))
        v))))

(defn read-document
  "Reads a .json file with the strict reader, anything else as EDN. Keys become keywords."
  [path]
  (let [text (slurp path)]
    (walk/keywordize-keys
     (if (str/ends-with? (str/lower-case (str path)) ".json")
       (parse-json text)
       (edn/read-string text)))))

;; ---------------------------------------------------------------------------
;; HPA spec normalization and validation (autoscaling/v2 rules)
;; ---------------------------------------------------------------------------

(defn- enum [x] (when (or (string? x) (keyword? x) (symbol? x)) (str/lower-case (name x))))

(defn- quantity-or-error [x path err!]
  (try (parse-quantity-milli x)
       (catch Exception e (err! path ": " (.getMessage e)) nil)))

(defn- normalize-target [target kind path err!]
  (let [t (enum (:type target))]
    (case t
      "utilization"
      (let [u (:averageUtilization target)]
        (when-not (= kind :resource) (err! path ".type: Utilization is only valid for Resource metrics"))
        (when-not (and (integer? u) (pos? u)) (err! path ".averageUtilization must be a positive integer"))
        {:type :utilization :utilization u})
      "averagevalue"
      (let [q (when (contains? target :averageValue) (quantity-or-error (:averageValue target) (str path ".averageValue") err!))]
        (when-not (contains? target :averageValue) (err! path ".averageValue is required for AverageValue"))
        (when (and q (not (pos? q))) (err! path ".averageValue must be positive"))
        {:type :average-value :milli q})
      "value"
      (let [q (when (contains? target :value) (quantity-or-error (:value target) (str path ".value") err!))]
        (when-not (#{:object :external} kind) (err! path ".type: Value is only valid for Object and External metrics"))
        (when-not (contains? target :value) (err! path ".value is required for Value"))
        (when (and q (not (pos? q))) (err! path ".value must be positive"))
        {:type :value :milli q})
      (do (err! path ".type must be Utilization, AverageValue or Value, got " (pr-str (:type target)))
          nil))))

(defn- normalize-metric [m idx err!]
  (let [path (str "metrics[" idx "]")
        kind (enum (:type m))]
    (case kind
      ("resource" "containerresource")
      (let [body (if (= kind "resource") (:resource m) (:containerResource m))
            rname (some-> (:name body) name)]
        (when-not rname (err! path ": resource name is required"))
        {:kind :resource :name rname :series (keyword (or rname "?"))
         :container (:container body)
         :target (normalize-target (:target body) :resource (str path ".target") err!)})
      ("pods" "object" "external")
      (let [k (keyword kind)
            body (get m k)
            mname (some-> body :metric :name name)]
        (when-not mname (err! path ": metric.name is required"))
        (let [target (normalize-target (:target body) k (str path ".target") err!)]
          (when (and (= k :pods) target (not= :average-value (:type target)))
            (err! path ".target.type must be AverageValue for Pods metrics"))
          {:kind k :name mname :series (keyword (or mname "?")) :target target}))
      (do (err! path ".type must be Resource, ContainerResource, Pods, Object or External, got " (pr-str (:type m)))
          nil))))

(defn- normalize-rules [raw defaults path err!]
  (let [raw (or raw {})
        window (or (:stabilizationWindowSeconds raw) (:window defaults))
        select (if (contains? raw :selectPolicy)
                 (case (enum (:selectPolicy raw)) "max" :max "min" :min "disabled" :disabled
                       (do (err! path ".selectPolicy must be Max, Min or Disabled") :max))
                 (:select defaults))
        policies (if (contains? raw :policies)
                   (vec (map-indexed
                         (fn [i p]
                           (let [pp (str path ".policies[" i "]")
                                 t (case (enum (:type p)) "pods" :pods "percent" :percent
                                         (do (err! pp ".type must be Pods or Percent") :pods))
                                 v (:value p) per (:periodSeconds p)]
                             (when-not (and (integer? v) (pos? v)) (err! pp ".value must be a positive integer"))
                             (when-not (and (integer? per) (< 0 per (inc max-policy-period)))
                               (err! pp ".periodSeconds must be an integer in 1.." max-policy-period))
                             {:type t :value v :period per}))
                         (:policies raw)))
                   (:policies defaults))
        tolerance (when (contains? raw :tolerance)
                    (when-let [q (quantity-or-error (:tolerance raw) (str path ".tolerance") err!)]
                      (when (neg? q) (err! path ".tolerance must not be negative"))
                      (/ q 1000.0)))]
    (when (and (some? window) (not (and (integer? window) (<= 0 window max-stabilization-window))))
      (err! path ".stabilizationWindowSeconds must be an integer in 0.." max-stabilization-window))
    (when (and (contains? raw :policies) (empty? policies))
      (err! path ".policies must specify at least one policy"))
    {:window window :select select :policies policies :tolerance tolerance}))

(defn normalize-hpa
  "Turns an HPA object or bare spec (JSON or EDN, autoscaling/v2 field names)
  into the internal form. Returns {:hpa .. :errors [..] :notes [..]}."
  [doc ctl]
  (let [errs (volatile! []) notes (volatile! [])
        err! (fn [& parts] (vswap! errs conj (apply str parts)))
        spec (if (map? (:spec doc)) (:spec doc) doc)
        min-r (get spec :minReplicas 1)
        max-r (:maxReplicas spec)
        raw-metrics (:metrics spec)
        metrics (if (seq raw-metrics)
                  (vec (keep-indexed (fn [i m] (normalize-metric m i err!)) raw-metrics))
                  (do (vswap! notes conj (str "no metrics given, using the API default: cpu Utilization "
                                              default-cpu-utilization "%"))
                      [{:kind :resource :name "cpu" :series :cpu
                        :target {:type :utilization :utilization default-cpu-utilization}}]))
        behavior (:behavior spec)]
    (when-not (and (integer? min-r) (>= min-r 0)) (err! "minReplicas must be an integer >= 0"))
    (when-not (and (integer? max-r) (>= max-r 1)) (err! "maxReplicas must be an integer >= 1"))
    (when (and (integer? min-r) (integer? max-r) (> min-r max-r)) (err! "minReplicas must not exceed maxReplicas"))
    (when (and (= 0 min-r) (not-every? #(#{:object :external} (:kind %)) metrics))
      (err! "minReplicas 0 needs at least one Object or External metric and only those (HPAScaleToZero)"))
    (let [b (when (map? behavior)
              {:up (normalize-rules (:scaleUp behavior) default-scale-up "behavior.scaleUp" err!)
               :down (normalize-rules (:scaleDown behavior)
                                      {:window (:downscale-stabilization-seconds ctl)
                                       :select :max :policies default-scale-down-policies :tolerance nil}
                                      "behavior.scaleDown" err!)})]
      {:hpa {:min min-r :max max-r :metrics metrics :behavior b}
       :errors @errs
       :notes @notes})))

;; ---------------------------------------------------------------------------
;; Scenario normalization
;; ---------------------------------------------------------------------------

(defn- deep-merge [a b]
  (if (and (map? a) (map? b)) (merge-with deep-merge a b) (if (some? b) b a)))

(defn- series-points [pts path err!]
  (if-not (and (sequential? pts) (seq pts))
    (do (err! path " must be a non empty vector of [seconds value] points") [])
    (let [pts (vec (for [p pts]
                     (if (and (sequential? p) (= 2 (count p)) (integer? (first p)))
                       [(long (first p)) (quantity-or-error (second p) path err!)]
                       (do (err! path ": every point must be [integer-seconds value]") [0 0]))))]
      (when-not (apply <= (map first pts)) (err! path ": points must be sorted by time"))
      (when (some #(and (second %) (neg? (second %))) pts) (err! path ": values must not be negative"))
      (mapv (fn [[t v]] [t (or v 0)]) pts))))

(defn normalize-scenario
  "Merges defaults, converts quantities to milli and checks that every metric
  has a load series. Returns {:scenario .. :errors [..]}."
  [raw hpa]
  (let [errs (volatile! [])
        err! (fn [& parts] (vswap! errs conj (apply str parts)))
        s (deep-merge default-scenario raw)
        ctl (merge default-controller (:controller s))
        pod (:pod s)
        load (into {} (for [[k pts] (:load s)] [(keyword (name k)) (series-points pts (str "load." (name k)) err!)]))
        serving (keyword (name (or (:serving s) :cpu)))
        conv (fn [m path] (into {} (for [[k v] m] [(keyword (name k)) (quantity-or-error v (str path "." (name k)) err!)])))
        requests (conv (:requests pod) "pod.requests")
        startup (conv (:startup pod) "pod.startup")
        capacity (when (contains? pod :capacity) (quantity-or-error (:capacity pod) "pod.capacity" err!))
        nonneg-int (fn [v path] (when-not (and (integer? v) (>= v 0)) (err! path " must be an integer >= 0")))]
    (doseq [[k path] [[:duration-seconds "duration-seconds"]]]
      (when-not (and (integer? (get s k)) (pos? (get s k))) (err! path " must be a positive integer")))
    (nonneg-int (:initial-replicas s) "initial-replicas")
    (nonneg-int (:metric-lag-seconds s) "metric-lag-seconds")
    (nonneg-int (:flap-window-seconds s) "flap-window-seconds")
    (when-not (integer? (:seed s)) (err! "seed must be an integer"))
    (when-not (and (number? (:metric-noise s)) (<= 0 (:metric-noise s) 1)) (err! "metric-noise must be a number in 0..1"))
    (doseq [k [:pending-seconds :ready-seconds :metric-delay-seconds]]
      (nonneg-int (get pod k) (str "pod." (name k))))
    (doseq [k [:sync-period-seconds :cpu-initialization-seconds :initial-readiness-delay-seconds
               :metric-window-seconds :downscale-stabilization-seconds]]
      (when-not (and (integer? (get ctl k)) (>= (get ctl k) (if (= k :sync-period-seconds) 1 0)))
        (err! "controller." (name k) " must be an integer" (when (= k :sync-period-seconds) " >= 1"))))
    (when-not (and (number? (:tolerance ctl)) (<= 0 (:tolerance ctl))) (err! "controller.tolerance must be a number >= 0"))
    (when-not (and capacity (pos? capacity)) (err! "pod.capacity is required: how much of the serving series one ready pod can absorb"))
    (when-not (contains? load serving) (err! "load has no series for serving key " serving))
    (doseq [m (:metrics hpa)]
      (when-not (contains? load (:series m))
        (err! "load has no series named " (:series m) " for metric " (:name m)))
      (when (and (= :resource (:kind m)) (= :utilization (get-in m [:target :type]))
                 (not (pos? (or (get requests (:series m)) 0))))
        (err! "pod.requests." (name (:series m)) " must be positive for a Utilization target")))
    {:scenario (assoc s :controller ctl :load load :serving serving
                      :pod (assoc pod :requests requests :startup startup :capacity capacity))
     :errors @errs}))

;; ---------------------------------------------------------------------------
;; Deterministic noise: stateless hash of (seed, time, pod, metric), so adding a
;; metric or a sweep variant never shifts another stream.
;; ---------------------------------------------------------------------------

(def ^:private gamma -7046029254386353131)

(defn- mix64 [^long z]
  (let [z (unchecked-multiply (bit-xor z (unsigned-bit-shift-right z 30)) -4658895280553007687)
        z (unchecked-multiply (bit-xor z (unsigned-bit-shift-right z 27)) -7723592293110705685)]
    (bit-xor z (unsigned-bit-shift-right z 31))))

(defn noise-factor
  "Multiplier in [1 - amp, 1 + amp], uniform, never below zero."
  [seed amp t pod-id metric-idx]
  (if (zero? amp)
    1.0
    (let [h (mix64 (unchecked-add (mix64 (unchecked-add (long seed) (unchecked-multiply (long t) gamma)))
                                  (unchecked-add (unchecked-multiply (long pod-id) 1000003) (long metric-idx))))
          u (* (double (unsigned-bit-shift-right h 11)) 1.1102230246251565E-16)]
      (max 0.0 (+ 1.0 (* (double amp) (- (* 2.0 u) 1.0)))))))

;; ---------------------------------------------------------------------------
;; Pod lifecycle. A pod is {:id :created :deleted}. Phases are derived from the
;; scenario timings so the past can be queried exactly for lagged metrics.
;; ---------------------------------------------------------------------------

(defn- pod-start [pod-cfg p] (+ (:created p) (:pending-seconds pod-cfg)))
(defn- pod-ready-at [pod-cfg p] (+ (pod-start pod-cfg p) (:ready-seconds pod-cfg)))

(defn- alive-at? [p t]
  (and (<= (:created p) t) (let [d (:deleted p)] (or (nil? d) (< t d)))))

(defn- phase-at [pod-cfg p t]
  (cond (< t (pod-start pod-cfg p)) :pending
        (< t (pod-ready-at pod-cfg p)) :starting
        :else :ready))

(defn- ready-count-at [pod-cfg pods t]
  (count (filter #(and (alive-at? % t) (= :ready (phase-at pod-cfg % t))) pods)))

(defn series-at
  "Linear interpolation over sorted [t milli] points, flat outside the range."
  [points t]
  (let [n (count points)]
    (cond
      (zero? n) 0.0
      (<= t (first (first points))) (double (second (first points)))
      (>= t (first (peek points))) (double (second (peek points)))
      :else (loop [i 1]
              (let [[t1 v1] (points i)]
                (if (<= t t1)
                  (let [[t0 v0] (points (dec i))]
                    (if (= t1 t0)
                      (double v1)
                      (+ v0 (* (- v1 v0) (/ (double (- t t0)) (- t1 t0))))))
                  (recur (inc i))))))))

;; ---------------------------------------------------------------------------
;; Replica calculator. These functions follow pkg/controller/podautoscaler
;; replica_calculator.go closely, including integer truncation of utilization.
;; ---------------------------------------------------------------------------

(defn within-tolerance?
  "tolerances.isWithin: (1 - down) <= ratio <= (1 + up)."
  [{:keys [up down]} ratio]
  (and (<= (- 1.0 down) ratio) (<= ratio (+ 1.0 up))))

(defn group-pods
  "Splits pod views into ready count and unready, missing and ignored id sets.
  views: [{:id :pending? :start :ready? :transition}], metrics: {id {:value :ts}}."
  [views metrics cpu? now ctl]
  (reduce
   (fn [acc {:keys [id pending? start ready? transition]}]
     (let [metric (get metrics id)]
       (cond
         pending? (update acc :ignored conj id)
         (nil? metric) (update acc :missing conj id)
         (and cpu?
              (if (> (+ start (:cpu-initialization-seconds ctl)) now)
                (or (not ready?) (< (:ts metric) (+ transition (:metric-window-seconds ctl))))
                (and (not ready?) (> (+ start (:initial-readiness-delay-seconds ctl)) transition))))
         (update acc :unready conj id)
         :else (update acc :ready-count inc))))
   {:ready-count 0 :unready #{} :missing #{} :ignored #{}}
   views))

(defn resource-utilization-ratio
  "GetResourceUtilizationRatio: utilization is integer truncated percent."
  [metric-values requests target-util]
  (let [[mt rt] (reduce (fn [[mt rt] [id v]]
                          (if-let [r (get requests id)] [(+ mt v) (+ rt r)] [mt rt]))
                        [0 0] metric-values)]
    (when (pos? rt)
      (/ (double (quot (* mt 100) rt)) target-util))))

(defn plain-usage-ratio
  "GetMetricUsageRatio: integer average of milli values over target."
  [metric-values target-milli]
  (/ (double (quot (reduce + 0 (vals metric-values)) (count metric-values))) target-milli))

(defn calc-pod-replicas
  "Shared body of GetResourceReplicas and calcPlainMetricReplicas.
  ratio-fn maps {id value} to a usage ratio, fill-down is the value assumed for
  missing pods when scaling down."
  [{:keys [views metrics cpu? now ctl tol current ratio-fn fill-down]}]
  (let [{:keys [ready-count unready missing ignored]} (group-pods views metrics cpu? now ctl)
        values (into {} (for [[id m] metrics :when (not (or (ignored id) (unready id)))] [id (:value m)]))]
    (if (empty? values)
      {:error "did not receive metrics for targeted pods (pods might be unready)"}
      (let [ratio (ratio-fn values)]
        (if (nil? ratio)
          {:error "no pod requests for the metric resource"}
          (let [up-with-unready (and (seq unready) (> ratio 1.0))
                base {:ratio ratio :ready ready-count :unready (count unready) :missing (count missing)}]
            (if (and (not up-with-unready) (empty? missing))
              (if (within-tolerance? tol ratio)
                (assoc base :replicas current :note :within-tolerance)
                (assoc base :replicas (long (Math/ceil (* ratio ready-count)))))
              (let [filled (cond-> values
                             (and (seq missing) (< ratio 1.0)) (into (map (fn [id] [id (fill-down id)]) missing))
                             (and (seq missing) (> ratio 1.0)) (into (map (fn [id] [id 0]) missing))
                             up-with-unready (into (map (fn [id] [id 0]) unready)))
                    r2 (ratio-fn filled)]
                (cond
                  (or (within-tolerance? tol r2) (and (< ratio 1.0) (> r2 1.0)) (and (> ratio 1.0) (< r2 1.0)))
                  (assoc base :replicas current :ratio-adjusted r2 :note :held-by-missing-or-unready)
                  :else
                  (let [n (long (Math/ceil (* r2 (count filled))))]
                    (if (or (and (< r2 1.0) (> n current)) (and (> r2 1.0) (< n current)))
                      (assoc base :replicas current :ratio-adjusted r2 :note :direction-flip-blocked)
                      (assoc base :replicas n :ratio-adjusted r2))))))))))))

(defn usage-ratio-replica-count
  "getUsageRatioReplicaCount for Object and External Value targets."
  [current ratio ready-pods tol]
  (cond
    (zero? current) {:replicas (long (Math/ceil ratio)) :ratio ratio}
    (within-tolerance? tol ratio) {:replicas current :ratio ratio :note :within-tolerance}
    :else {:replicas (long (Math/ceil (* ratio ready-pods))) :ratio ratio}))

(defn per-pod-replica-count
  "GetExternalPerPodMetricReplicas and GetObjectPerPodMetricReplicas."
  [current usage-milli target-milli tol]
  (let [ratio (/ (double usage-milli) (* (double target-milli) current))]
    (if (within-tolerance? tol ratio)
      {:replicas current :ratio ratio :note :within-tolerance}
      {:replicas (long (Math/ceil (/ (double usage-milli) target-milli))) :ratio ratio})))

;; ---------------------------------------------------------------------------
;; Observation: what the metrics pipeline would hand the controller at time t
;; ---------------------------------------------------------------------------

(defn- pod-usage [scn pods o series]
  (let [pc (:pod scn)
        rc (ready-count-at pc pods o)
        total (series-at (get (:load scn) series) o)]
    (fn [p]
      (case (phase-at pc p o)
        :ready (if (pos? rc) (/ total rc) 0.0)
        :starting (double (get (:startup pc) series 0))
        :pending nil))))

(defn observe
  "Builds pod views at t and per pod metric samples taken at t minus the lag."
  [scn pods t metric-idx metric seed]
  (let [pc (:pod scn)
        lag (:metric-lag-seconds scn)
        o (- t lag)
        live (filter #(alive-at? % t) pods)
        views (mapv (fn [p]
                      (let [start (pod-start pc p) ready-at (pod-ready-at pc p) ready? (>= t ready-at)]
                        {:id (:id p) :pending? (< t start) :start start :ready? ready?
                         :transition (if ready? ready-at start)}))
                    live)
        usage (pod-usage scn pods o (:series metric))
        noise (:metric-noise scn)
        metrics (into {}
                      (for [p live
                            :when (and (alive-at? p o) (>= o (+ (pod-start pc p) (:metric-delay-seconds pc))))
                            :let [u (usage p)]
                            :when u]
                        [(:id p) {:value (long (* u (noise-factor seed noise o (:id p) metric-idx))) :ts o}]))]
    {:views views :metrics metrics :observed-at o}))

(defn metric-proposal
  "One metric's replica proposal at time t, or {:error ..}."
  [scn hpa current pods t metric-idx metric seed tol]
  (let [ctl (:controller scn)
        {:keys [views metrics observed-at]} (observe scn pods t metric-idx metric seed)
        target (:target metric)
        noise (noise-factor seed (:metric-noise scn) observed-at -1 metric-idx)
        scalar (fn [] (long (* noise (series-at (get (:load scn) (:series metric)) observed-at))))]
    (case (:kind metric)
      :resource
      (let [requests (into {} (map (fn [v] [(:id v) (get-in scn [:pod :requests (:series metric)] 0)]) views))
            cpu? (= "cpu" (:name metric))]
        (if (= :utilization (:type target))
          (let [u (:utilization target)
                fallback (max 100 u)]
            (calc-pod-replicas {:views views :metrics metrics :cpu? cpu? :now t :ctl ctl :tol tol :current current
                                :ratio-fn #(resource-utilization-ratio % requests u)
                                :fill-down (fn [id] (quot (* (get requests id 0) fallback) 100))}))
          (calc-pod-replicas {:views views :metrics metrics :cpu? cpu? :now t :ctl ctl :tol tol :current current
                              :ratio-fn #(plain-usage-ratio % (:milli target))
                              :fill-down (constantly (:milli target))})))
      :pods
      (calc-pod-replicas {:views views :metrics metrics :cpu? false :now t :ctl ctl :tol tol :current current
                          :ratio-fn #(plain-usage-ratio % (:milli target))
                          :fill-down (constantly (:milli target))})
      (:object :external)
      (let [usage (scalar)]
        (if (= :value (:type target))
          (usage-ratio-replica-count current (/ (double usage) (:milli target))
                                     (count (filter #(and (not (:pending? %)) (:ready? %)) views)) tol)
          (per-pod-replica-count current usage (:milli target) tol))))))

;; ---------------------------------------------------------------------------
;; Normalization: stabilization windows and scaling policies (horizontal.go)
;; ---------------------------------------------------------------------------

(defn change-in-period
  "getReplicasChangePerPeriod: sum of events strictly after now - period."
  [events period now]
  (reduce + 0 (map :n (filter #(> (:t %) (- now period)) events))))

(defn scale-up-limit
  "calculateScaleUpLimitWithScalingRules, counting both up and down events."
  [current up-events down-events {:keys [select policies]} now]
  (if (= select :disabled)
    current
    (reduce (fn [acc {:keys [type value period]}]
              (let [start (+ (- current (change-in-period up-events period now))
                             (change-in-period down-events period now))
                    proposed (if (= type :pods)
                               (+ start value)
                               (long (Math/ceil (* start (+ 1.0 (/ value 100.0))))))]
                ((if (= select :min) min max) acc proposed)))
            (if (= select :min) Long/MAX_VALUE Long/MIN_VALUE)
            policies)))

(defn scale-down-limit
  "calculateScaleDownLimitWithBehaviors. Percent truncates toward zero like int32()."
  [current up-events down-events {:keys [select policies]} now]
  (if (= select :disabled)
    current
    (reduce (fn [acc {:keys [type value period]}]
              (let [start (+ (- current (change-in-period up-events period now))
                             (change-in-period down-events period now))
                    proposed (if (= type :pods)
                               (- start value)
                               (long (* start (- 1.0 (/ value 100.0)))))]
                ((if (= select :min) max min) acc proposed)))
            (if (= select :min) Long/MIN_VALUE Long/MAX_VALUE)
            policies)))

(defn stabilize-with-behavior
  "stabilizeRecommendationWithBehaviors. recs are prior unstabilized proposals."
  [recs current desired {:keys [up down]} now]
  (let [up-cut (- now (:window up)) down-cut (- now (:window down))
        up-rec (reduce min desired (map :r (filter #(> (:t %) up-cut) recs)))
        down-rec (reduce max desired (map :r (filter #(> (:t %) down-cut) recs)))]
    (-> current (max up-rec) (min down-rec))))

(defn stabilize-legacy
  "stabilizeRecommendation: max over the downscale window. A sample exactly at
  the cutoff counts here, while the behavior path excludes it."
  [recs desired window now]
  (reduce max desired (map :r (remove #(< (:t %) (- now window)) recs))))

(defn rate-limit-with-behavior
  "convertDesiredReplicasWithBehaviorRate. Returns [replicas reason]."
  [current desired hpa up-events down-events now]
  (let [{:keys [up down]} (:behavior hpa)]
    (cond
      (> desired current)
      (let [limit (max current (scale-up-limit current up-events down-events up now))
            [allowed reason] (if (> (:max hpa) limit) [limit "ScaleUpLimit"] [(:max hpa) "TooManyReplicas"])]
        (if (> desired allowed) [allowed reason] [desired "DesiredWithinRange"]))
      (< desired current)
      (let [limit (min current (scale-down-limit current up-events down-events down now))
            [allowed reason] (if (< (:min hpa) limit) [limit "ScaleDownLimit"] [(:min hpa) "TooFewReplicas"])]
        (if (< desired allowed) [allowed reason] [desired "DesiredWithinRange"]))
      :else [desired "DesiredWithinRange"])))

(defn rate-limit-legacy
  "convertDesiredReplicasWithRules: up to max(2x, 4) per sync, then min and max."
  [current desired hpa]
  (let [limit (long (max (* legacy-scale-up-factor current) legacy-scale-up-minimum))
        [allowed reason] (if (> (:max hpa) limit) [limit "ScaleUpLimit"] [(:max hpa) "TooManyReplicas"])]
    (cond (< desired (:min hpa)) [(:min hpa) "TooFewReplicas"]
          (> desired allowed) [allowed reason]
          :else [desired "DesiredWithinRange"])))

;; ---------------------------------------------------------------------------
;; One reconcile pass
;; ---------------------------------------------------------------------------

(defn- tolerances [hpa ctl]
  (let [base (:tolerance ctl) b (:behavior hpa)]
    {:up (or (get-in b [:up :tolerance]) base)
     :down (or (get-in b [:down :tolerance]) base)}))

(defn compute-replicas-for-metrics
  "Max over metric proposals. Fails the pass when every metric is invalid, or
  when some are invalid and the valid ones would scale down."
  [scn hpa current pods t seed]
  (let [tol (tolerances hpa (:controller scn))
        props (vec (map-indexed (fn [i m] (metric-proposal scn hpa current pods t i m seed tol)) (:metrics hpa)))
        valid (remove :error props)
        best (reduce max 0 (map :replicas valid))
        invalid (count (filter :error props))]
    (if (or (>= invalid (count props)) (and (pos? invalid) (< best current)))
      {:error (:error (first (filter :error props))) :proposals props}
      {:replicas best :proposals props})))

(defn reconcile
  "Runs the controller at time t. Returns [state decision]."
  [scn hpa state t seed]
  (let [{:keys [current recs up-events down-events]} state
        ctl (:controller scn)
        behavior (:behavior hpa)
        decision {:t t :current current}]
    (cond
      (and (zero? current) (not (zero? (:min hpa))))
      [state (assoc decision :desired current :reason "ScalingDisabled")]

      (> current (:max hpa))
      [state (assoc decision :desired (:max hpa) :reason "AboveMaxReplicas")]

      (< current (:min hpa))
      [state (assoc decision :desired (:min hpa) :reason "BelowMinReplicas")]

      :else
      (let [{:keys [error replicas proposals]} (compute-replicas-for-metrics scn hpa current (:pods state) t seed)
            decision (assoc decision :proposals proposals)]
        (if error
          [state (assoc decision :desired current :reason "InvalidMetrics" :error error)]
          (let [stabilized (if behavior
                             (stabilize-with-behavior recs current replicas behavior t)
                             (stabilize-legacy recs replicas (:downscale-stabilization-seconds ctl) t))
                [desired rate-reason] (if behavior
                                        (rate-limit-with-behavior current stabilized hpa up-events down-events t)
                                        (rate-limit-legacy current stabilized hpa))
                keep-for (if behavior
                           (max (get-in behavior [:up :window]) (get-in behavior [:down :window]))
                           (:downscale-stabilization-seconds ctl))
                reason (cond (not= rate-reason "DesiredWithinRange") rate-reason
                             (> stabilized replicas) "ScaleDownStabilized"
                             (< stabilized replicas) "ScaleUpStabilized"
                             :else rate-reason)]
            [(assoc state :recs (conj (filterv #(>= (:t %) (- t keep-for 1)) recs) {:t t :r replicas}))
             (assoc decision :proposal replicas :stabilized stabilized :desired desired :reason reason)]))))))

;; ---------------------------------------------------------------------------
;; Applying a decision: create pods, or delete in ReplicaSet victim order
;; ---------------------------------------------------------------------------

(defn victim-order
  "ReplicaSet deletion ranking, simplified to what the simulator models:
  pending before starting before ready, then the most recently ready, then newest."
  [pod-cfg pods t]
  (sort-by (fn [p] [({:pending 0 :starting 1 :ready 2} (phase-at pod-cfg p t))
                    (- (pod-ready-at pod-cfg p))
                    (- (:created p))
                    (- (:id p))])
           (filter #(alive-at? % t) pods)))

(defn apply-decision [scn hpa state {:keys [desired current]} t]
  (let [pc (:pod scn)
        prune (fn [pods] (filterv #(or (nil? (:deleted %)) (> (:deleted %) (- t (:metric-lag-seconds scn) 2))) pods))
        keep-events (fn [evs] (filterv #(> (:t %) (- t max-policy-period 1)) evs))
        record? (some? (:behavior hpa))]
    (cond
      (> desired current)
      (let [k (- desired current)
            ids (range (:next-id state) (+ (:next-id state) k))]
        (-> state
            (update :pods #(into (prune %) (map (fn [id] {:id id :created t :deleted nil}) ids)))
            (assoc :next-id (+ (:next-id state) k) :current desired)
            (update :up-events #(cond-> (keep-events %) record? (conj {:t t :n k})))))

      (< desired current)
      (let [k (- current desired)
            victims (set (map :id (take k (victim-order pc (:pods state) t))))]
        (-> state
            (update :pods (fn [ps] (prune (mapv #(if (victims (:id %)) (assoc % :deleted t) %) ps))))
            (assoc :current desired)
            (update :down-events #(cond-> (keep-events %) record? (conj {:t t :n k})))))

      :else (update state :pods prune))))

;; ---------------------------------------------------------------------------
;; Closed loop simulation and scoring
;; ---------------------------------------------------------------------------

(defn count-flaps
  "A flap is a scale event in the opposite direction of the previous one
  within window seconds."
  [events window]
  (count (filter (fn [[a b]] (and (not= (pos? (- (:to a) (:from a))) (pos? (- (:to b) (:from b))))
                                 (<= (- (:t b) (:t a)) window)))
                 (partition 2 1 events))))

(defn simulate
  "Runs one seed end to end. Returns the scored run with its decision timeline."
  [scn hpa seed]
  (let [pc (:pod scn)
        ctl (:controller scn)
        sync (:sync-period-seconds ctl)
        duration (:duration-seconds scn)
        n0 (:initial-replicas scn)
        warm (- (+ (:pending-seconds pc) (:ready-seconds pc) (:metric-delay-seconds pc)
                   (:cpu-initialization-seconds ctl) (:metric-window-seconds ctl)
                   (:metric-lag-seconds scn) 1))
        serving (get (:load scn) (:serving scn))
        capacity (:capacity pc)
        init {:pods (mapv (fn [id] {:id id :created warm :deleted nil}) (range n0))
              :next-id n0 :current n0 :recs [] :up-events [] :down-events []}]
    (loop [t 0 state init
           acc {:decisions [] :events [] :pod-seconds 0 :sat-seconds 0 :unserved 0.0
                :episodes [] :open nil :peak 0 :at-max-seconds 0}]
      (if (>= t duration)
        (let [acc (if-let [o (:open acc)] (update acc :episodes conj (assoc o :end duration)) acc)
              events (:events acc)]
          {:seed seed
           :decisions (:decisions acc)
           :events events
           :scale-ups (count (filter #(> (:to %) (:from %)) events))
           :scale-downs (count (filter #(< (:to %) (:from %)) events))
           :flaps (count-flaps events (:flap-window-seconds scn))
           :saturation-seconds (:sat-seconds acc)
           :unserved-unit-seconds (/ (:unserved acc) 1000.0)
           :episodes (mapv #(assoc % :seconds (- (:end %) (:start %))) (:episodes acc))
           :pod-hours (/ (:pod-seconds acc) 3600.0)
           :peak-replicas (:peak acc)
           :at-max-seconds (:at-max-seconds acc)
           :final-replicas (:current state)
           :reasons (frequencies (map :reason (:decisions acc)))})
        (let [[state acc]
              (if (zero? (mod t sync))
                (let [[state d] (reconcile scn hpa state t seed)
                      state' (apply-decision scn hpa state d t)
                      acc (update acc :decisions conj (assoc d :demand (series-at serving t)))
                      acc (if (not= (:desired d) (:current d))
                            (update acc :events conj {:t t :from (:current d) :to (:desired d) :reason (:reason d)})
                            acc)]
                  [state' acc])
                [state acc])
              pods (:pods state)
              alive (count (filter #(alive-at? % t) pods))
              ready (ready-count-at pc pods t)
              demand (series-at serving t)
              cap (* ready capacity)
              short (- demand cap)
              saturated? (> short 0.5)
              acc (cond-> (-> acc
                              (update :pod-seconds + alive)
                              (update :peak max alive)
                              (update :at-max-seconds + (if (>= (:current state) (:max hpa)) 1 0)))
                    saturated? (-> (update :sat-seconds inc) (update :unserved + short))
                    (and saturated? (nil? (:open acc))) (assoc :open {:start t :peak-short 0.0})
                    saturated? (update-in [:open :peak-short] max short)
                    (and (not saturated?) (:open acc)) (-> (update :episodes conj (assoc (:open acc) :end t))
                                                           (assoc :open nil)))]
          (recur (inc t) state acc))))))

(defn worst-of
  "Aggregates several seeds into the worst case per metric."
  [runs]
  {:seeds (mapv :seed runs)
   :flaps (reduce max 0 (map :flaps runs))
   :saturation-seconds (reduce max 0 (map :saturation-seconds runs))
   :unserved-unit-seconds (reduce max 0.0 (map :unserved-unit-seconds runs))
   :pod-hours (reduce max 0.0 (map :pod-hours runs))
   :scale-events (reduce max 0 (map #(count (:events %)) runs))
   :peak-replicas (reduce max 0 (map :peak-replicas runs))
   :at-max-seconds (reduce max 0 (map :at-max-seconds runs))
   :longest-episode (reduce max 0 (map :seconds (mapcat :episodes runs)))})

(defn check-gates [worst {:keys [max-flaps max-saturation-seconds max-pod-hours]}]
  (vec (for [[k limit] [[:flaps max-flaps] [:saturation-seconds max-saturation-seconds] [:pod-hours max-pod-hours]]
             :when (some? limit)]
         {:gate k :limit limit :value (get worst k) :pass (<= (get worst k) limit)})))

;; ---------------------------------------------------------------------------
;; Static findings: configuration traps that do not need a simulation to see
;; ---------------------------------------------------------------------------

(defn static-findings [hpa scn]
  (let [b (:behavior hpa)
        sync (get-in scn [:controller :sync-period-seconds])
        f (fn [sev id msg] {:severity sev :id id :message msg})]
    (cond-> []
      (nil? b)
      (conj (f :info :legacy-behavior
               (str "no behavior block: scale up is capped at max(2x, 4) replicas per sync and scale down "
                    "uses the controller flag window of " (get-in scn [:controller :downscale-stabilization-seconds]) "s")))

      (= (:min hpa) (:max hpa))
      (conj (f :high :min-equals-max "minReplicas equals maxReplicas, the HPA can never change the replica count"))

      (and b (= :disabled (get-in b [:up :select])))
      (conj (f :high :scale-up-disabled "scaleUp selectPolicy is Disabled, load spikes will never add pods"))

      (and b (not= :disabled (get-in b [:down :select])) (< (get-in b [:down :window]) (* 4 sync)))
      (conj (f :medium :short-scale-down-window
               (str "scaleDown stabilizationWindowSeconds " (get-in b [:down :window])
                    "s is under four sync periods, metric noise alone can remove pods")))

      (and b (>= (get-in b [:up :window]) 60))
      (conj (f :medium :slow-scale-up-window
               (str "scaleUp stabilizationWindowSeconds " (get-in b [:up :window])
                    "s takes the minimum recommendation over that window, spikes wait that long")))

      (and b (some #(< (:period %) sync) (concat (get-in b [:up :policies]) (get-in b [:down :policies]))))
      (conj (f :medium :policy-period-below-sync
               (str "a policy periodSeconds is shorter than the " sync
                    "s sync period, so its window expires between passes and the limit applies per pass")))

      (and b (or (get-in b [:up :tolerance]) (get-in b [:down :tolerance])))
      (conj (f :info :configurable-tolerance
               "per direction tolerance needs the HPAConfigurableTolerance feature gate on the control plane"))

      (and (some #(= "cpu" (:name %)) (:metrics hpa))
           (> (get-in scn [:pod :ready-seconds]) (get-in scn [:controller :cpu-initialization-seconds])))
      (conj (f :medium :readiness-beyond-cpu-init
               "pods take longer to become Ready than the CPU initialization period, startup CPU can leak into decisions"))

      (some :container (:metrics hpa))
      (conj (f :info :container-resource "ContainerResource metrics are modeled as single container pods")))))

;; ---------------------------------------------------------------------------
;; Sweeps over an HPA field, multi seed runs, report
;; ---------------------------------------------------------------------------

(defn- parse-scalar [s]
  (cond (re-matches #"-?\d+" s) (Long/parseLong s)
        (re-matches #"-?\d*\.\d+" s) (Double/parseDouble s)
        :else s))

(defn parse-sweep
  "\"behavior.scaleDown.stabilizationWindowSeconds=0,60,300\" into {:path [..] :values [..]}."
  [s]
  (let [[p vs] (str/split s #"=" 2)]
    (when (or (str/blank? p) (str/blank? vs))
      (throw (ex-info (str "sweep must look like path=v1,v2: " s) {})))
    {:label p
     :path (mapv #(if (re-matches #"\d+" %) (Long/parseLong %) (keyword %)) (str/split p #"\."))
     :values (mapv parse-scalar (str/split vs #","))}))

(defn- assoc-path [doc path v]
  (let [base (if (map? (:spec doc)) [:spec] [])]
    (assoc-in doc (into base path) v)))

(defn evaluate
  "Validates and simulates one HPA document over every requested seed."
  [hpa-doc scn-raw {:keys [seeds] :or {seeds 1}}]
  (let [ctl (merge default-controller (:controller scn-raw))
        {:keys [hpa errors notes]} (normalize-hpa hpa-doc ctl)
        {:keys [scenario] :as ns} (when (empty? errors) (normalize-scenario scn-raw hpa))
        errors (into errors (:errors ns))]
    (if (seq errors)
      {:errors errors}
      (let [base-seed (:seed scenario)
            runs (mapv #(simulate scenario hpa (+ base-seed %)) (range seeds))]
        {:hpa hpa :scenario scenario :notes notes
         :findings (static-findings hpa scenario)
         :runs runs
         :worst (worst-of runs)}))))

(defn run-all
  "Baseline plus one variant per sweep value. Each result carries its gates."
  [hpa-doc scn-raw opts]
  (let [variants (cons {:label "as written" :doc hpa-doc}
                       (when-let [{:keys [label path values]} (:sweep opts)]
                         (for [v values] {:label (str label "=" v) :doc (assoc-path hpa-doc path v)})))]
    (vec (for [{:keys [label doc]} variants]
           (let [r (evaluate doc scn-raw opts)]
             (cond-> (assoc r :label label)
               (:worst r) (assoc :gates (check-gates (:worst r) opts))))))))

(defn- passes? [r] (and (:worst r) (every? :pass (:gates r))))

(defn- fmt [x] (if (float? x) (format "%.2f" (double x)) (str x)))

(defn- describe-rules [{:keys [window select policies tolerance]}]
  (str "window " window "s " (str/capitalize (name select))
       " [" (str/join ", " (map #(str (str/capitalize (name (:type %))) " " (:value %) "/" (:period %) "s") policies)) "]"
       (when tolerance (str " tolerance " tolerance))))

(defn render-text [results]
  (let [sb (StringBuilder.)
        line (fn [& xs] (.append sb (apply str xs)) (.append sb "\n"))]
    (line "HPA Behavior Simulator")
    (doseq [r results]
      (line "")
      (line "== " (:label r))
      (if (:errors r)
        (do (line "  invalid:") (doseq [e (:errors r)] (line "    - " e)))
        (let [{:keys [hpa scenario worst]} r
              b (:behavior hpa)]
          (line "  replicas " (:min hpa) ".." (:max hpa)
                "  metrics " (str/join ", " (map #(str (name (:kind %)) ":" (:name %)) (:metrics hpa)))
                "  seeds " (count (:runs r)) "  duration " (:duration-seconds scenario) "s"
                "  sync " (get-in scenario [:controller :sync-period-seconds]) "s")
          (if b
            (do (line "  scaleUp   " (describe-rules (:up b)))
                (line "  scaleDown " (describe-rules (:down b))))
            (line "  behavior  legacy (none set)"))
          (doseq [n (:notes r)] (line "  note: " n))
          (doseq [{:keys [severity id message]} (:findings r)]
            (line "  [" (name severity) "] " (name id) ": " message))
          (line "  worst case over seeds " (str/join "," (:seeds worst)) ":")
          (line "    scale events " (:scale-events worst) ", flaps " (:flaps worst)
                " (window " (:flap-window-seconds scenario) "s)")
          (line "    saturated " (:saturation-seconds worst) "s, longest episode " (:longest-episode worst)
                "s, unserved " (fmt (:unserved-unit-seconds worst)) " " (name (:serving scenario)) "-seconds")
          (line "    pod hours " (fmt (:pod-hours worst)) ", peak replicas " (:peak-replicas worst)
                ", seconds at maxReplicas " (:at-max-seconds worst))
          (let [run (first (:runs r))]
            (line "    reasons (seed " (:seed run) "): "
                  (str/join ", " (map (fn [[k v]] (str k " " v)) (sort-by (comp - val) (:reasons run)))))
            (when (seq (:events run))
              (line "    first events (seed " (:seed run) "): "
                    (str/join "  " (map #(str "t=" (:t %) " " (:from %) "->" (:to %) " " (:reason %))
                                        (take 8 (:events run)))))))
          (doseq [{:keys [gate limit value pass]} (:gates r)]
            (line "  gate " (name gate) " " (fmt value) " <= " (fmt limit) " " (if pass "PASS" "FAIL"))))))
    (when (> (count results) 1)
      (let [ok (filter passes? results)]
        (line "")
        (if (seq ok)
          (line "cheapest passing variant: " (:label (apply min-key #(get-in % [:worst :pod-hours]) ok)))
          (line "no variant passes every gate"))))
    (str sb)))

(defn timeline-csv
  "Decision rows for the first seed of a result."
  [result]
  (let [run (first (:runs result))
        header "t,demand,current,proposal,stabilized,desired,reason,ratios,error"]
    (str/join "\n"
              (cons header
                    (for [d (:decisions run)]
                      (str/join ","
                                [(:t d) (format "%.3f" (/ (:demand d) 1000.0)) (:current d)
                                 (or (:proposal d) "") (or (:stabilized d) "") (:desired d) (:reason d)
                                 (str/join ";" (map #(if-let [x (:ratio %)] (format "%.3f" (double x)) "err")
                                                    (:proposals d)))
                                 (str "\"" (str/replace (or (:error d) "") "\"" "'") "\"")]))))))

;; ---------------------------------------------------------------------------
;; CLI
;; ---------------------------------------------------------------------------

(def usage
  (str "usage: HpaBehaviorSimulator.clj --hpa HPA.json|HPA.edn --scenario SCENARIO.edn\n"
       "         [--seeds N] [--sweep path=v1,v2,...] [--timeline out.csv] [--format text|edn]\n"
       "         [--max-flaps N] [--max-saturation-seconds N] [--max-pod-hours X]\n"
       "exit codes: 0 pass, 1 a gate failed (with --sweep: no variant passed), 2 bad input\n"))

(defn parse-args [args]
  (loop [[a v & more :as all] args opts {:seeds 1 :format "text"}]
    (if (empty? all)
      opts
      (let [need (fn [] (when (nil? v) (throw (ex-info (str a " needs a value") {}))) v)
            num (fn [parse] (try (parse (need)) (catch NumberFormatException _ (throw (ex-info (str a " needs a number") {})))))]
        (case a
          "--hpa" (recur more (assoc opts :hpa (need)))
          "--scenario" (recur more (assoc opts :scenario (need)))
          "--seeds" (recur more (assoc opts :seeds (num #(Long/parseLong %))))
          "--sweep" (recur more (assoc opts :sweep (parse-sweep (need))))
          "--timeline" (recur more (assoc opts :timeline (need)))
          "--format" (recur more (assoc opts :format (need)))
          "--max-flaps" (recur more (assoc opts :max-flaps (num #(Long/parseLong %))))
          "--max-saturation-seconds" (recur more (assoc opts :max-saturation-seconds (num #(Long/parseLong %))))
          "--max-pod-hours" (recur more (assoc opts :max-pod-hours (num #(Double/parseDouble %))))
          (throw (ex-info (str "unknown argument " a) {})))))))

(defn run
  "CLI entry. Returns the exit code instead of exiting so tests can call it."
  [args]
  (try
    (let [opts (parse-args args)]
      (when-not (and (:hpa opts) (:scenario opts)) (throw (ex-info "--hpa and --scenario are required" {})))
      (when-not (pos? (:seeds opts)) (throw (ex-info "--seeds must be positive" {})))
      (when-not (#{"text" "edn"} (:format opts)) (throw (ex-info "--format must be text or edn" {})))
      (let [results (run-all (read-document (:hpa opts)) (read-document (:scenario opts)) opts)
            base (first results)]
        (if (= "edn" (:format opts))
          (println (pr-str (mapv #(dissoc % :runs :scenario) results)))
          (print (render-text results)))
        (flush)
        (when (and (:timeline opts) (:runs base))
          (spit (:timeline opts) (str (timeline-csv base) "\n")))
        (cond
          (:errors base) 2
          (:sweep opts) (if (some passes? results) 0 1)
          (passes? base) 0
          :else 1)))
    (catch Exception e
      (binding [*out* *err*]
        (println (str "error: " (.getMessage e)))
        (print usage)
        (flush))
      2)))

(when (seq *command-line-args*)
  (System/exit (run *command-line-args*)))
