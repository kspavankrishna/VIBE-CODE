(ns hpa-behavior-simulator-test
  (:require [clojure.test :refer [deftest is testing run-tests]]
            [clojure.java.io :as io]))

(load-file (.getPath (io/file (or (System/getProperty "simulator.dir") ".") "HpaBehaviorSimulator.clj")))
(require '[hpa-behavior-simulator :as hs])

(def ctl hs/default-controller)
(def tol {:up 0.1 :down 0.1})

(deftest quantities
  (is (= 500 (hs/parse-quantity-milli "500m")))
  (is (= 1500 (hs/parse-quantity-milli "1.5")))
  (is (= 1500 (hs/parse-quantity-milli 1.5)))
  (is (= 2000 (hs/parse-quantity-milli 2)))
  (is (= (* 1000 1024 1024) (hs/parse-quantity-milli "1Mi")))
  (is (= 1 (hs/parse-quantity-milli "0.1m")) "milli values round up like MilliValue")
  (is (thrown? Exception (hs/parse-quantity-milli "12 cores"))))

(deftest json-reader
  (is (= {"a" [1 2.5 true false nil "x\nyé"]} (hs/parse-json "{\"a\":[1,2.5,true,false,null,\"x\\ny\\u00e9\"]}")))
  (is (thrown-with-msg? Exception #"trailing" (hs/parse-json "{} {}")))
  (is (thrown-with-msg? Exception #"offset" (hs/parse-json "{\"a\":01}")))
  (is (thrown? Exception (hs/parse-json "[1,]"))))

(defn- view [id & {:keys [pending? ready? start] :or {pending? false ready? true start -1000}}]
  {:id id :pending? pending? :start start :ready? ready? :transition (if ready? (+ start 10) start)})

(defn- cpu-calc [views metrics current]
  (let [requests (into {} (map (fn [v] [(:id v) 500]) views))]
    (hs/calc-pod-replicas {:views views :metrics metrics :cpu? true :now 0 :ctl ctl :tol tol :current current
                           :ratio-fn #(hs/resource-utilization-ratio % requests 50)
                           :fill-down (fn [id] (quot (* (requests id) 100) 100))})))

(deftest replica-calculator
  (testing "inside the tolerance band nothing changes"
    (is (= 4 (:replicas (cpu-calc (map view (range 4)) (zipmap (range 4) (repeat {:value 270 :ts -10})) 4)))))
  (testing "fast path uses ready pod count, not spec replicas"
    (let [views (concat (map view (range 4)) [(view 9 :pending? true)])
          r (cpu-calc views (zipmap (range 4) (repeat {:value 500 :ts -10})) 5)]
      (is (= 8 (:replicas r)))))
  (testing "missing pods count as full request on scale down and block it"
    (let [views (map view (range 4))
          r (cpu-calc views (zipmap (range 2) (repeat {:value 200 :ts -10})) 4)]
      (is (= 4 (:replicas r)))
      (is (= :held-by-missing-or-unready (:note r)))))
  (testing "unready pods count as zero on scale up"
    (let [views (concat (map view (range 2)) [(view 5 :ready? false :start -20) (view 6 :ready? false :start -20)])
          metrics (zipmap [0 1 5 6] (repeat {:value 400 :ts -5}))
          r (cpu-calc views metrics 4)]
      (is (= 2 (:unready r)))
      (is (= 4 (:replicas r)) "zero filled unready pods flip the ratio, so the scale up is held")
      (is (= :held-by-missing-or-unready (:note r)))))
  (testing "utilization is truncated to an integer percent before dividing"
    (is (= (/ 55.0 50) (hs/resource-utilization-ratio {1 277 2 277} {1 500 2 500} 50)))))

(deftest policies
  (testing "default scale up policy: max of +4 pods and +100 percent"
    (is (= 6 (hs/scale-up-limit 2 [] [] hs/default-scale-up 100)))
    (is (= 20 (hs/scale-up-limit 10 [] [] hs/default-scale-up 100))))
  (testing "events inside the period reduce the remaining budget"
    (is (= 6 (hs/scale-up-limit 6 [{:t 95 :n 4}] [] hs/default-scale-up 100)))
    (is (= 12 (hs/scale-up-limit 6 [{:t 80 :n 4}] [] hs/default-scale-up 100)) "event outside 15s period"))
  (testing "Min select picks the smallest change"
    (is (= 4 (hs/scale-up-limit 2 [] [] (assoc hs/default-scale-up :select :min) 0))))
  (testing "percent scale down truncates toward zero"
    (is (= 6 (hs/scale-down-limit 10 [] [] {:select :max :policies [{:type :percent :value 35 :period 60}]} 0))))
  (testing "disabled returns current"
    (is (= 7 (hs/scale-down-limit 7 [] [] {:select :disabled :policies []} 0)))))

(deftest stabilization
  (let [b {:up {:window 0} :down {:window 300}}]
    (is (= 9 (hs/stabilize-with-behavior [{:t 100 :r 9}] 10 4 b 300)) "max over the down window")
    (is (= 4 (hs/stabilize-with-behavior [{:t 0 :r 9}] 10 4 b 300)) "sample at the cutoff is excluded"))
  (is (= 9 (hs/stabilize-legacy [{:t 0 :r 9}] 4 300 300)) "legacy path includes the cutoff sample")
  (is (= [8 "ScaleUpLimit"] (hs/rate-limit-legacy 4 20 {:min 1 :max 50})))
  (is (= [4 "TooFewReplicas"] (hs/rate-limit-legacy 6 2 {:min 4 :max 50}))))

(deftest victims
  (let [pc {:pending-seconds 10 :ready-seconds 30}
        pods [{:id 0 :created 0} {:id 1 :created 50} {:id 2 :created 990} {:id 3 :created 975}]]
    (is (= [2 3 1 0] (map :id (hs/victim-order pc pods 1000))))))

(deftest flaps
  (is (= 2 (hs/count-flaps [{:t 0 :from 3 :to 5} {:t 100 :from 5 :to 3} {:t 200 :from 3 :to 4} {:t 2000 :from 4 :to 2}] 600))))

(deftest validation
  (let [{:keys [errors]} (hs/normalize-hpa {:minReplicas 5 :maxReplicas 2
                                            :behavior {:scaleDown {:policies [{:type "Percent" :value 0 :periodSeconds 4000}]}}}
                                           ctl)]
    (is (some #(re-find #"minReplicas" %) errors))
    (is (some #(re-find #"value must be" %) errors))
    (is (some #(re-find #"periodSeconds" %) errors))))

(deftest end-to-end
  (let [dir (or (System/getProperty "simulator.dir") ".")
        hpa (hs/read-document (io/file dir "ExampleHpa.json"))
        scn (hs/read-document (io/file dir "ExampleScenario.edn"))
        a (hs/evaluate hpa scn {:seeds 2})
        b (hs/evaluate hpa scn {:seeds 2})]
    (is (nil? (:errors a)))
    (is (= (:worst a) (:worst b)) "same seeds give identical results")
    (is (pos? (get-in a [:worst :scale-events])))
    (let [calm (hs/evaluate (assoc-in hpa [:spec :behavior :scaleDown :stabilizationWindowSeconds] 300) scn {:seeds 2})]
      (is (<= (get-in calm [:worst :flaps]) (get-in a [:worst :flaps]))))))

(let [{:keys [fail error]} (run-tests 'hpa-behavior-simulator-test)]
  (System/exit (if (zero? (+ fail error)) 0 1)))
