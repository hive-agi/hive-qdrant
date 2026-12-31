(ns hive-qdrant.keep-vector-on-embed-failure-test
  "A slot that opts in (:keep-vector-on-embed-failure?, the kanban slot) lands
   an update whose embed failed on the vector it already has, marked stale.
   Moving a card must not depend on the embedder. Every other slot still
   refuses the write."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [hive-qdrant.circuit :as circuit]
            [hive-qdrant.fake-qdrant :as fake]
            [hive-qdrant.queue :as q]
            [hive-qdrant.store :as store]
            [hive-spi.memory.ports :as proto]))

(use-fixtures :each
  (fn [f]
    (circuit/force-reset!)
    (q/clear!)
    (f)
    (circuit/force-reset!)
    (q/clear!)))

(defn- live-store
  "[store client down?]: while @down? is true every embed throws."
  [extra]
  (let [down? (atom false)
        s     (store/create-store
               (merge {:collection-name "test-keep-vector" :vector-size 4
                       :embedder (fn [text]
                                   (when @down? (throw (ex-info "Embedding chain ran out of time" {})))
                                   [(double (count text)) 1.0 0.0 0.0])}
                      extra))
        c     (fake/client)]
    (reset! (:client-atom s) {:client c})
    (reset! (:connected?-atom s) true)
    [s c down?]))

(def ^:private card
  {:id "k1" :type :note :content "todo card" :tags ["kanban" "todo"]})

(def ^:private move {:content "inreview card" :tags ["kanban" "inreview"]})

(deftest an-opted-in-slot-lands-the-move-on-the-stored-vector
  (let [[s c down?] (live-store {:keep-vector-on-embed-failure? true})]
    (proto/add-entry! s card)
    (let [before (fake/point-vector c "k1")]
      (reset! down? true)
      (let [r (proto/update-entry! s "k1" move)]
        (is (= "k1" (:id r)) "the write is accepted")
        (is (true? (:embedding-stale r)) "and says its vector is old"))
      (is (= before (fake/point-vector c "k1")))
      (is (= "inreview card" (:content (fake/payload c "k1"))))
      (is (= ["kanban" "inreview"] (:tags (fake/payload c "k1"))))
      (testing "the next update that embeds clears the mark"
        (reset! down? false)
        (proto/update-entry! s "k1" {:content "done card"})
        (is (= [9.0 1.0 0.0 0.0] (fake/point-vector c "k1")))
        (is (not (contains? (fake/payload c "k1") :embedding-stale)))))))

(deftest the-embed-text-is-not-stored-by-the-fallback
  (let [[s c down?] (live-store {:keep-vector-on-embed-failure? true})]
    (proto/add-entry! s card)
    (reset! down? true)
    (proto/update-entry! s "k1" {:content "CIPHERTEXT" :embed-text "plain"})
    (is (= "CIPHERTEXT" (:content (fake/payload c "k1"))))
    (is (not (contains? (fake/payload c "k1") :embed-text)))))

(deftest any-other-slot-still-refuses-the-write
  (let [[s c down?] (live-store {})]
    (proto/add-entry! s card)
    (reset! down? true)
    (let [r (proto/update-entry! s "k1" move)]
      (is (= :qdrant/embed-failed (:error r)))
      (is (= "Embedding chain ran out of time" (:message r))))
    (is (= "todo card" (:content (fake/payload c "k1"))))))

(deftest an-update-that-leaves-nothing-to-embed-is-still-refused
  (doseq [down [false true]
          blank ["" "   " nil]]
    (testing (pr-str {:embedder-down? down :content blank})
      (let [[s c down?] (live-store {:keep-vector-on-embed-failure? true})]
        (proto/add-entry! s card)
        (reset! down? down)
        (is (= :qdrant/embed-failed
               (:error (proto/update-entry! s "k1" {:content blank}))))
        (is (= "todo card" (:content (fake/payload c "k1"))))))))

(deftest a-new-entry-without-a-vector-is-still-refused
  (let [[s c down?] (live-store {:keep-vector-on-embed-failure? true})]
    (reset! down? true)
    (is (= :qdrant/embed-failed (:error (proto/add-entry! s card))))
    (is (nil? (fake/payload c "k1")))))

(deftest only-the-kanban-manifest-opts-in
  (let [config #(:addon/config (edn/read-string (slurp (io/resource (str "META-INF/hive-addons/" %)))))]
    (is (true? (:keep-vector-on-embed-failure? (config "hive-qdrant-kanban.edn"))))
    (is (nil? (:keep-vector-on-embed-failure? (config "hive-qdrant.edn"))))))
