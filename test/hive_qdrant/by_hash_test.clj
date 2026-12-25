(ns hive-qdrant.by-hash-test
  "The :vectors-by-content-hash capability: query-entries with
   :content-hashes answers one row per hash it holds, with the point's
   vector, in one round trip; and store-status names the space the
   collection's vectors live in when the collection records one."
  (:require [clojure.test :refer [deftest is testing]]
            [hive-qdrant.circuit :as circuit]
            [hive-qdrant.connect :as connect]
            [hive-qdrant.fake-qdrant :as fake]
            [hive-qdrant.space :as espace]
            [hive-qdrant.store :as store]
            [hive-spi.embeddings.space :as space]
            [hive-spi.memory.ports :as proto])
  (:import [hive_qdrant.fake_qdrant IFakeQdrant]))

(defn- live-store [client]
  (circuit/force-reset!)
  (let [s (store/create-store {:collection-name "test-by-hash" :vector-size 4})]
    (reset! (:client-atom s) {:client client})
    (reset! (:connected?-atom s) true)
    s))

(defn- seed! [s rows]
  (doseq [[id pid h v] rows]
    (proto/add-entry! s {:id id :type "snippet" :tags ["carto"] :project-id pid
                         :content "(defn f [])" :content-hash h :embedding v})))

(def ^:private rows
  [["a1" "main" "h1" [1.0 0.0 0.0 0.0]]
   ["a2" "wt"   "h1" [1.0 0.0 0.0 0.0]]
   ["b1" "main" "h2" [0.0 1.0 0.0 0.0]]
   ["c1" "main" "h3" [0.0 0.0 1.0 0.0]]])

(deftest the-capability-is-declared
  (is (some #{:vectors-by-content-hash}
            (:capabilities (proto/store-status (live-store (fake/client)))))))

(deftest one-row-per-hash-with-its-vector
  (let [s (live-store (fake/client))]
    (seed! s rows)
    (let [found (proto/query-entries s {:content-hashes ["h1" "h2" "absent" "h1"]
                                        :output-fields ["content-hash" "tags"]})]
      (is (= {"h1" [1.0 0.0 0.0 0.0] "h2" [0.0 1.0 0.0 0.0]}
             (into {} (map (juxt :content-hash :embedding)) found)))
      (is (= 2 (count found)) "two points of h1 answer one row, an absent hash none"))
    (testing "the hash is answered even when the projection leaves it out"
      (is (= ["h3"] (map :content-hash (proto/query-entries s {:content-hashes ["h3"]
                                                               :output-fields ["tags"]})))))
    (is (= [] (proto/query-entries s {:content-hashes []})))))

(deftest one-round-trip-whatever-the-number-of-hashes
  (let [c     (fake/client)
        s     (live-store c)
        calls (atom [])]
    (seed! s rows)
    (reset! (:client-atom s)
            {:client (reify IFakeQdrant
                       (queryBatchAsync [_ coll reqs]
                         (swap! calls conj [coll (count reqs)])
                         (.queryBatchAsync ^IFakeQdrant c coll reqs)))})
    (is (= 3 (count (proto/query-entries s {:content-hashes ["h1" "h2" "h3"]}))))
    (is (= [["test-by-hash" 3]] @calls))))

(deftest a-failed-lookup-answers-a-failure-and-not-an-empty-page
  (let [r (proto/query-entries (live-store (fake/broken-client "UNAVAILABLE: down"))
                               {:content-hashes ["h1"]})]
    (is (map? r))
    (is (false? (:success? r)))))

(deftest a-plain-query-is-unchanged
  (let [s (live-store (fake/client))]
    (seed! s rows)
    (let [found (proto/query-entries s {:limit 10})]
      (is (= 4 (count found)))
      (is (not-any? :embedding found)))))

(def ^:private qwen
  (space/->space {:provider :ollama :model "qwen3-embedding:4b" :digest "d1" :dimension 4}))

(deftest the-recorded-space-is-the-stamp-of-the-collection
  (let [cfg {:collection-name "c" :embedding-space qwen}]
    (testing "stamped"
      (let [c (fake/seed-collection! (fake/client) "c" (espace/space->qdrant-metadata qwen))]
        (is (= qwen (connect/recorded-space {:client c} cfg)))))
    (testing "a legacy collection records none"
      (is (nil? (connect/recorded-space {:client (fake/seed-collection! (fake/client) "c" {})} cfg))))
    (testing "an unreadable stamp is no stamp, never a throw"
      (is (nil? (connect/recorded-space {:client (fake/client)} cfg))))))

(deftest store-status-names-the-recorded-space
  (let [s (live-store (fake/client))]
    (is (not (contains? (proto/store-status s) :embedding-space)))
    (swap! (:client-atom s) assoc :recorded-space qwen)
    (is (= qwen (:embedding-space (proto/store-status s))))))
