(ns hive-qdrant.payload-index-test
  "Payload indexes: where they live (RAM or disk) and how they are changed.

   A keyword index qdrant creates without params lives in RAM. On
   carto-snippets (4 M points) the four keyword indexes are gigabytes of the
   container's resident set. These tests pin:

     - the ensure path creates a missing index with on_disk true when the
       store config asks for it, and without params otherwise
     - an index whose schema matches is left alone (no create is sent)
     - an index whose schema differs is NOT rebuilt by the ensure path (a
       rebuild over 4 M points leaves filters slow for minutes); it is
       reported in the return value instead
     - `rebuild-payload-index!` is a dry run unless :i-mean-it true, and
       answers the schema before and after

   Everything runs against hive-qdrant.fake-qdrant; nothing reaches a qdrant."
  (:require [clojure.test :refer [deftest is testing]]
            [hive-qdrant.addon :as addon]
            [hive-qdrant.connect :as connect]
            [hive-qdrant.fake-qdrant :as fake]
            [hive-qdrant.store :as store]
            [hive-spi.memory.ports :as proto])
  (:import [io.qdrant.client.grpc Collections$PayloadSchemaType]))

(def ^:private coll "idx_test")

(def ^:private fields #{"tags" "type" "project-id" "content-hash"})

(def ^:private keyword-type Collections$PayloadSchemaType/Keyword)

(defn- cfg [on-disk?]
  (cond-> {:collection-name coll :vector-size 4}
    (some? on-disk?) (assoc :payload-index-on-disk? on-disk?)))

(defn- in-ram-collection
  "A fake holding COLL with the four keyword indexes created without
   params, which is what every boot so far left on carto-snippets."
  []
  (let [c (fake/client)]
    (fake/seed-collection! c coll {})
    (doseq [f fields] (fake/seed-index! c coll f keyword-type nil))
    c))

(defn- statuses [report]
  (into {} (map (fn [[f r]] [f (:status r)])) (:indexes report)))

;; ---- ensure: fresh collection ----------------------------------------------

(deftest a-fresh-collection-gets-on-disk-keyword-indexes
  (let [c      (fake/client)
        report (connect/ensure-collection! {:client c} (cfg true))
        calls  (fake/index-calls c)]
    (is (= fields (set (map :field calls))))
    (is (every? #(= :create (:op %)) calls))
    (is (every? #(= keyword-type (:type %)) calls))
    (is (every? #(true? (:on-disk %)) calls) (pr-str calls))
    (is (= (zipmap fields (repeat :created)) (statuses report)))
    (is (= coll (:collection report)))))

(deftest without-the-key-the-indexes-are-created-as-before
  (doseq [on-disk? [nil false]]
    (testing (str ":payload-index-on-disk? " (pr-str on-disk?))
      (let [c (fake/client)]
        (connect/ensure-collection! {:client c} (cfg on-disk?))
        (is (= 4 (count (fake/index-calls c))))
        (is (every? #(nil? (:params %)) (fake/index-calls c))
            "no params: the request the store sent before this change")))))

;; ---- ensure: existing collection -------------------------------------------

(deftest a-matching-index-is-left-alone
  (let [c (fake/client)]
    (connect/ensure-collection! {:client c} (cfg true))
    (fake/reset-index-calls! c)
    (let [report (connect/ensure-collection! {:client c} (cfg true))]
      (is (= [] (fake/index-calls c)) "the second ensure sends no index request")
      (is (= (zipmap fields (repeat :match)) (statuses report))))))

(deftest an-in-ram-index-is-reported-and-not-rebuilt
  (let [c      (in-ram-collection)
        report (connect/ensure-collection! {:client c} (cfg true))]
    (is (= [] (fake/index-calls c)) "no delete, no create: nothing is rebuilt at boot")
    (is (= (zipmap fields (repeat :mismatch)) (statuses report)))
    (is (= {:type :keyword :on-disk? false}
           (select-keys (get-in report [:indexes "tags" :have]) [:type :on-disk?])))
    (is (= {:type :keyword :on-disk? true} (get-in report [:indexes "tags" :want])))
    (is (= (sort fields) (sort (:mismatched report))))))

(deftest an-in-ram-index-matches-when-on-disk-is-not-asked-for
  (let [c      (in-ram-collection)
        report (connect/ensure-collection! {:client c} (cfg false))]
    (is (= [] (fake/index-calls c)))
    (is (= (zipmap fields (repeat :match)) (statuses report)))
    (is (empty? (:mismatched report)))))

(deftest only-the-missing-index-is-created
  (let [c (fake/client)]
    (fake/seed-collection! c coll {})
    (doseq [f (disj fields "content-hash")] (fake/seed-index! c coll f keyword-type nil))
    (let [report (connect/ensure-collection! {:client c} (cfg true))]
      (is (= [{:op :create :field "content-hash" :on-disk true}]
             (mapv #(select-keys % [:op :field :on-disk]) (fake/index-calls c))))
      (is (= :created (get-in report [:indexes "content-hash" :status])))
      (is (= :mismatch (get-in report [:indexes "tags" :status]))))))

(deftest an-unreadable-schema-sends-no-index-request
  (testing "the collection exists, its schema cannot be read: a create could
            rebuild an index, so none is sent"
    (let [c      (in-ram-collection)
          client (reify hive_qdrant.fake_qdrant.IFakeQdrant
                   (collectionExistsAsync [_ n] (.collectionExistsAsync c n))
                   (getCollectionInfoAsync [_ _]
                     (throw (RuntimeException. "UNAVAILABLE: info down")))
                   (createPayloadIndexAsync [_ a b d e f g h]
                     (.createPayloadIndexAsync c a b d e f g h)))
          report (connect/ensure-collection! {:client client} (cfg true))]
      (is (= [] (fake/index-calls c)))
      (is (= (zipmap fields (repeat :unread)) (statuses report))))))

(deftest the-store-wrapper-answers-the-report
  (let [c      (in-ram-collection)
        report (#'store/ensure-collection! {:client c} (cfg true))]
    (is (= (zipmap fields (repeat :mismatch)) (statuses report)))))

;; ---- rebuild ---------------------------------------------------------------

(deftest rebuild-is-a-dry-run-by-default
  (let [c (in-ram-collection)
        r (connect/rebuild-payload-index! {:client c} {:collection-name coll :field "tags"})]
    (is (true? (:dry-run? r)))
    (is (= [] (fake/index-calls c)) "a dry run sends nothing")
    (is (= {:type :keyword :on-disk? false} (select-keys (:before r) [:type :on-disk?])))
    (is (= {:type :keyword :on-disk? true} (:after r)) "the schema the rebuild would create")
    (is (= [:delete :create] (mapv :op (:plan r))))))

(deftest rebuild-with-i-mean-it-deletes-and-recreates-on-disk
  (let [c (in-ram-collection)
        r (connect/rebuild-payload-index! {:client c} {:collection-name coll
                                                       :field           "tags"
                                                       :i-mean-it       true})]
    (is (false? (:dry-run? r)))
    (is (= [[:delete "tags"] [:create "tags"]]
           (mapv (juxt :op :field) (fake/index-calls c))))
    (is (true? (:on-disk (second (fake/index-calls c)))))
    (is (= {:type :keyword :on-disk? false} (select-keys (:before r) [:type :on-disk?])))
    (is (= {:type :keyword :on-disk? true} (select-keys (:after r) [:type :on-disk?])))
    (testing "the ensure path now finds tags matching"
      (fake/reset-index-calls! c)
      (let [report (connect/ensure-collection! {:client c} (cfg true))]
        (is (= :match (get-in report [:indexes "tags" :status])))
        (is (= [] (fake/index-calls c)))))))

(deftest rebuild-of-a-missing-index-only-creates
  (let [c (fake/client)]
    (fake/seed-collection! c coll {})
    (let [r (connect/rebuild-payload-index! {:client c} {:collection-name coll
                                                         :field           "type"
                                                         :i-mean-it       true})]
      (is (nil? (:before r)))
      (is (= [:create] (mapv :op (fake/index-calls c)))))))

(deftest rebuild-refuses-a-non-keyword-on-disk-index
  (let [c (fake/client)]
    (fake/seed-collection! c coll {})
    (is (thrown? clojure.lang.ExceptionInfo
                 (connect/rebuild-payload-index! {:client c} {:collection-name coll
                                                              :field           "n"
                                                              :type            :integer
                                                              :i-mean-it       true})))
    (is (= [] (fake/index-calls c)))))

(deftest rebuild-through-a-store
  (let [c (in-ram-collection)
        s (store/create-store {:collection-name coll :vector-size 4})]
    (reset! (:client-atom s) {:client c})
    (reset! (:connected?-atom s) true)
    (is (true? (:dry-run? (store/rebuild-payload-index! s "tags"))))
    (is (= [] (fake/index-calls c)))
    (let [r (store/rebuild-payload-index! s "tags" {:i-mean-it true})]
      (is (true? (get-in r [:after :on-disk?])))
      (is (= coll (:collection r))))))

(deftest a-disconnected-store-refuses-the-rebuild
  (is (thrown? clojure.lang.ExceptionInfo
               (store/rebuild-payload-index! (store/create-store {}) "tags" {:i-mean-it true}))))

(deftest connect-reports-the-indexes
  (let [c (in-ram-collection)
        s (store/create-store {:collection-name coll :vector-size 4
                               :payload-index-on-disk? true})]
    ;; store binds open-client! to connect/open! at load, so the redef goes
    ;; on the store's own var. A redef of connect/open! does not reach it
    ;; and connect! would open a real client on localhost.
    (with-redefs [store/open-client! (fn [_] {:client c})]
      (let [r (proto/connect! s {})]
        (is (:success? r) (pr-str r))
        (is (= (sort fields) (sort (get-in r [:payload-indexes :mismatched]))))))))

;; ---- config ----------------------------------------------------------------

(deftest the-on-disk-key-resolves-per-slot
  (let [resolve-on-disk #'addon/payload-index-on-disk?
        host            (fn [m] (fn [k] (get m k)))]
    (testing "defaults: on for the carto slot, off for any other"
      (is (true? (resolve-on-disk {} :carto (host {}))))
      (is (false? (resolve-on-disk {} :kanban (host {})))))
    (testing "the host key services.<slot>-store.payload-index-on-disk? wins over the default"
      (is (false? (resolve-on-disk {} :carto
                                   (host {"services.carto-store.payload-index-on-disk?" false}))))
      (is (true? (resolve-on-disk {} :kanban
                                  (host {"services.kanban-store.payload-index-on-disk?" true}))))
      (is (false? (resolve-on-disk {} :carto
                                   (host {"services.carto-store.payload-index-on-disk?" "false"})))))
    (testing "the addon config wins over the host key"
      (is (true? (resolve-on-disk {:payload-index-on-disk? true} :kanban
                                  (host {"services.kanban-store.payload-index-on-disk?" false})))))))
