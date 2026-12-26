(ns hive-qdrant.connect
  "What the store does to a qdrant when it connects: open the client, then
   make sure the collection and its payload indexes exist.

   Split from hive-qdrant.store, which calls it from connect!.

   The client comes from `hive-qdrant.deadline/open-client`, which tells
   three stores apart:

     answered   the collection is ensured
     unreached  (refused, unroutable, packets dropped) the client is kept and
                nothing is sent: the store is down, and the circuit and the
                replay queue own what goes through that client
     silent     (connected, answers nothing) open! throws, and connect! fails"
  (:require [clj-qdrant.schema :as q-schema]
            [hive-qdrant.deadline :as deadline]
            [hive-qdrant.space :as espace]
            [taoensso.timbre :as log]
            [hive-spi.embeddings.space :as space])
  (:import [io.qdrant.client.grpc Collections$CollectionInfo Collections$CreateCollection
            Collections$KeywordIndexParams Collections$PayloadIndexParams
            Collections$PayloadSchemaInfo]
           [java.util.concurrent Future TimeUnit TimeoutException]))

(defn open!
  "Open a qdrant client from the store config CFG ({:host :port :api-key
   :tls?}, plus the two deadline keys). The client-map it answers carries
   CFG's read deadlines, so the reads sent through it use them. Throws when
   the server is connected and silent."
  [cfg]
  (deadline/with-deadlines (deadline/open-client cfg) cfg))

(defn- unresponsive
  "The :qdrant/unresponsive failure for STEP, a connect-time RPC the store
   did not answer within its deadline, caused by T."
  [step ^Throwable t]
  (ex-info (str "qdrant answered its health check and then no " step
                " (DEADLINE_EXCEEDED)")
           {:error :qdrant/unresponsive :step step}
           t))

(defn- timed-out?
  "True when T says the server did not answer in time: gRPC's
   DEADLINE_EXCEEDED, or the local budget of a `.get` running out."
  [^Throwable t]
  (or (instance? TimeoutException t) (deadline/deadline-exceeded? t)))

(def ^:const exists-probe-timeout-ms 5000)

;; =============================================================================
;; Payload indexes
;; =============================================================================
;;
;; A keyword index qdrant creates without params lives in RAM. On
;; carto-snippets (4 M points) the four keyword indexes are gigabytes of the
;; container's resident set, so the store can ask for them on disk
;; (:payload-index-on-disk? in the store config, which the addon resolves
;; per slot).
;;
;; The ensure path never changes an index that exists: a create on an
;; indexed field makes qdrant drop and rebuild it, and over millions of
;; points the filters that index serves are slow until the rebuild is done.
;; An existing index whose schema is not the wanted one is reported (log and
;; return value); `rebuild-payload-index!` is the supervised way to change it.

(def payload-index-fields
  "The payload indexes query-entries and find-duplicate filter on, as
   [field schema-type] pairs."
  [["tags" :keyword]
   ["type" :keyword]
   ["project-id" :keyword]
   ["content-hash" :keyword]])

(defn wanted-schema
  "The schema the store wants for an index of TYPE: {:type :on-disk?}."
  [type on-disk?]
  {:type type :on-disk? (boolean on-disk?)})

(defn- index-params
  "The PayloadIndexParams a create of SCHEMA sends: nil for an in-RAM index
   (the request the store always sent), keyword params with on_disk for an
   on-disk keyword index. Throws for an on-disk index of another type: only
   the keyword one is built here."
  ^Collections$PayloadIndexParams [{:keys [type on-disk?] :as schema}]
  (cond
    (not on-disk?) nil
    (= :keyword type) (-> (Collections$PayloadIndexParams/newBuilder)
                          (.setKeywordIndexParams
                           (-> (Collections$KeywordIndexParams/newBuilder)
                               (.setOnDisk true)
                               .build))
                          .build)
    :else (throw (ex-info (str "on-disk payload index of type " type " is not supported")
                          {:error :qdrant/unsupported-index-schema :schema schema}))))

(def ^:private schema-type->keyword
  (into {} (map (fn [[k v]] [v k])) q-schema/payload-schema-types))

(defn- info->schema
  "The schema of an existing index, read from its PayloadSchemaInfo:
   {:type :on-disk? :points}."
  [^Collections$PayloadSchemaInfo info]
  (let [params (when (.hasParams info) (.getParams info))
        kw     (when (and params (.hasKeywordIndexParams params))
                 (.getKeywordIndexParams params))]
    {:type     (get schema-type->keyword (.getDataType info) (keyword (str (.getDataType info))))
     :on-disk? (boolean (and kw (.hasOnDisk kw) (.getOnDisk kw)))
     :points   (.getPoints info)}))

(defn payload-schema
  "Boundary: IO. The payload indexes of COLLECTION-NAME as {field schema}
   (see `info->schema`), read under MS (default `exists-probe-timeout-ms`).
   CLIENT-MAP is the store's client-map (not a write view). Throws what the
   read throws."
  ([client-map collection-name]
   (payload-schema client-map collection-name exists-probe-timeout-ms))
  ([client-map collection-name ms]
   (let [view (deadline/bounded client-map ms)
         ^Collections$CollectionInfo info
         (.get ^Future (.getCollectionInfoAsync (:client view) ^String collection-name)
               (long ms) TimeUnit/MILLISECONDS)]
     (into {} (map (fn [[f i]] [f (info->schema i)])) (.getPayloadSchemaMap info)))))

(defn- schema-matches? [have want]
  (= want (select-keys have [:type :on-disk?])))

(defn- create-index!
  "Send one payload index create of SCHEMA for FIELD through the write view
   WRITER. wait is left unset, as the store always sent it: qdrant
   acknowledges and builds the index in the background."
  [writer collection-name field {:keys [type] :as schema}]
  (let [schema-type (or (get q-schema/payload-schema-types type)
                        (throw (ex-info (str "Unknown payload-schema type: " type)
                                        {:type type :valid (keys q-schema/payload-schema-types)})))]
    (.get ^Future (.createPayloadIndexAsync (:client writer) collection-name field
                                            schema-type (index-params schema) nil nil nil))))

(defn- delete-index!
  "Send one payload index delete for FIELD through the write view WRITER,
   waiting for qdrant to apply it."
  [writer collection-name field]
  (.get ^Future (.deletePayloadIndexAsync (:client writer) collection-name field true nil nil)))

(defn- read-existing-schema
  "{field schema} of COLLECTION-NAME, or ::unread when it cannot be read.
   The read waits no longer than a create would (the write deadline
   CLIENT-MAP was opened with, at most `exists-probe-timeout-ms`); one the
   store does not answer in time throws :qdrant/unresponsive."
  [client-map collection-name]
  (try
    (payload-schema client-map collection-name
                    (min exists-probe-timeout-ms (deadline/write-deadline-ms client-map {})))
    (catch Throwable t
      (when (timed-out? t) (throw (unresponsive "payload schema read" t)))
      (log/warn "hive-qdrant: could not read the payload indexes of" collection-name
                "- no index is created or changed:" (ex-message t))
      ::unread)))

(defn- ensure-one-index!
  "The report row for FIELD: create it when HAVE is nil, else compare."
  [writer collection-name field have want]
  (cond
    (= ::unread have)
    {:status :unread :want want}

    (nil? have)
    (try
      (create-index! writer collection-name field want)
      {:status :created :want want}
      (catch Throwable t
        (when (timed-out? t) (throw (unresponsive "payload index create" t)))
        (log/debug "payload index create failed for" field ":" (ex-message t))
        {:status :failed :want want :error (ex-message t)}))

    (schema-matches? have want)
    {:status :match :have have :want want}

    :else
    {:status :mismatch :have have :want want}))

(defn ensure-payload-indexes!
  "Make sure COLLECTION-NAME has the indexes of `payload-index-fields`.

   A missing index is created with the wanted schema (on disk when ON-DISK?).
   An existing one is never touched: one that matches is left alone, one
   that does not is reported (warned once per ensure, and listed under
   :mismatched) and keeps its schema until `rebuild-payload-index!` changes
   it. When the schema cannot be read, nothing is created or changed
   (status :unread): a create on an existing field would rebuild it.

   CLIENT-MAP reads the schema, WRITER (a write view) sends the creates.
   CREATED? says the collection was created by this ensure, so its schema is
   known to be empty. Answers:

     {:collection name :on-disk? bool
      :indexes {field {:status :created|:match|:mismatch|:unread|:failed
                       :want schema :have schema}}
      :mismatched [field ...]}"
  [client-map writer collection-name on-disk? created?]
  (let [existing (if created? {} (read-existing-schema client-map collection-name))
        indexes  (into {}
                       (map (fn [[field type]]
                              [field (ensure-one-index!
                                      writer collection-name field
                                      (if (= ::unread existing) ::unread (get existing field))
                                      (wanted-schema type on-disk?))]))
                       payload-index-fields)
        mismatched (vec (sort (keep (fn [[f r]] (when (= :mismatch (:status r)) f)) indexes)))]
    (when (seq mismatched)
      (log/warn "hive-qdrant:" collection-name "payload indexes" mismatched
                "do not have the wanted schema" (wanted-schema :keyword on-disk?)
                "- left as they are (a rebuild at boot would slow every filter for minutes);"
                "rebuild one with hive-qdrant.store/rebuild-payload-index!"))
    {:collection collection-name
     :on-disk?   (boolean on-disk?)
     :indexes    indexes
     :mismatched mismatched}))

(defn rebuild-payload-index!
  "Rebuild the payload index on FIELD of COLLECTION-NAME with on_disk true:
   delete it (when it exists), then create it. Never called at boot.

   A dry run unless :i-mean-it is true: it reads the current schema and
   answers the plan, sending nothing. Either way it answers

     {:dry-run? bool :collection :field :before schema-or-nil
      :after schema :plan [{:op :delete} {:op :create :schema}]}

   On a real run :after is the schema read back after the create, or the
   requested one with :pending? true when qdrant does not show it yet (it
   builds the index in the background; filters on FIELD are slow until it
   is done). TYPE defaults to :keyword, the only type built on disk here.
   CLIENT-MAP is the store's client-map; the writes carry the write
   deadline of CFG."
  [client-map {:keys [collection-name field type i-mean-it] :or {type :keyword} :as cfg}]
  (let [want   (wanted-schema type true)
        _      (index-params want)
        before (get (payload-schema client-map collection-name) field)
        plan   (cond-> []
                 before (conj {:op :delete :field field})
                 true   (conj {:op :create :field field :schema want}))
        base   {:collection collection-name :field field :before before :plan plan}]
    (if-not (true? i-mean-it)
      (assoc base :dry-run? true :after want
             :next "pass :i-mean-it true to delete and recreate the index")
      (let [writer (deadline/write-client client-map cfg)]
        (log/warn "hive-qdrant: rebuilding payload index" field "of" collection-name
                  {:before before :after want})
        (when before (delete-index! writer collection-name field))
        (create-index! writer collection-name field want)
        (let [after (get (payload-schema client-map collection-name) field)]
          (assoc base :dry-run? false
                 :after (if (and after (schema-matches? after want))
                          after
                          (assoc want :pending? true))))))))

(defn collection-exists?
  "Boundary: IO. Ask qdrant whether COLLECTION-NAME exists. true/false is
   the server's answer; nil means the probe itself failed (threw, or did not
   answer within `exists-probe-timeout-ms`), so the caller cannot tell and
   falls back to the create, which carries the write deadline.

   The probe RPC carries that budget as its gRPC deadline, so an unanswered
   probe is cancelled rather than left in flight behind the timed-out `.get`."
  [client-map collection-name]
  (try
    (let [client (:client (deadline/bounded client-map exists-probe-timeout-ms))]
      (boolean (.get ^Future (.collectionExistsAsync client collection-name)
                     exists-probe-timeout-ms TimeUnit/MILLISECONDS)))
    (catch Throwable t
      (log/debug "collection-exists? probe failed:" (ex-message t))
      nil)))

(defn- create-collection!
  "Send a CreateCollection for NAME through the write client WRITER: a single
   unnamed vector of VECTOR-SIZE under DISTANCE, stamped with SPACE in the
   collection metadata when SPACE is given. clj-qdrant's collection-create!
   carries no metadata, so the request is built here."
  [writer {:keys [name vector-size distance space]}]
  (let [b (-> (Collections$CreateCollection/newBuilder)
              (.setCollectionName ^String name)
              (.setVectorsConfig (q-schema/vectors-config {:size vector-size :distance distance})))]
    (when space
      (.putAllMetadata b ^java.util.Map (espace/space->qdrant-metadata space)))
    (.get ^Future (.createCollectionAsync (:client writer) (.build b)))
    {:name name :vector-size vector-size :distance distance :stamped? (some? space)}))

(defn- admit-existing!
  "Guard the existing collection COLLECTION-NAME for vectors of SPACE (see
   `ensure-collection!`). Throws :embedding-space-mismatch on another space,
   :qdrant/unresponsive on a metadata read past its deadline; any other
   failed read is logged and the collection admitted unverified."
  [client-map collection-name space]
  (let [md (try
             (espace/collection-metadata
              (deadline/bounded client-map exists-probe-timeout-ms) collection-name)
             (catch Throwable t
               (when (timed-out? t) (throw (unresponsive "collection metadata read" t)))
               (log/warn "hive-qdrant: could not read the embedding space of"
                         collection-name "- admitting it unverified:" (ex-message t))
               ::unread))]
    (when-not (= ::unread md)
      (espace/admit! collection-name space md))))

(defn ensure-collection!
  "Create the collection if missing + ensure payload indexes.

   Probes `collection-exists?` first so a reconnect against an existing
   collection never sends a create (whose ALREADY_EXISTS the java client
   logs at ERROR with a stack trace). When the probe answers false, or
   fails with an error (nil), it falls back to create-and-swallow: a
   concurrent creator may still win the race, and that 'already exists'
   stays benign.

   With :embedding-space in CFG (an EmbeddingSpace; its :metric is taken
   from :distance) the collection's provenance is guarded too:

     created now          stamped with the space in its qdrant metadata
     exists, same space   admitted
     exists, no stamp     legacy: admitted, warned once per collection
     exists, other space  throws ex-info :embedding-space-mismatch (both
                          spaces, the differing keys, :collection, remedy
                          #{:isolate :re-embed}), so connect! fails rather
                          than mixing two spaces in one collection

   A metadata read the store does not answer in time throws
   :qdrant/unresponsive; any other failed read leaves the space unverified,
   logged, and admitted like a legacy collection. Without :embedding-space
   (no nameable space, or a distance with no space metric) nothing is
   stamped or checked.

   Every RPC here is bounded: the probe by `exists-probe-timeout-ms`, the
   creates by the write deadline (`deadline/write-client`). One the store
   does not answer in time throws :qdrant/unresponsive, so connect! fails
   instead of parking on a store that answered its health check and then
   stalled.

   A client opened on a store it could not reach (`:reached? false`) sends
   nothing: every create would fail, or wait out its deadline for a
   connection that is not coming."
  [client-map {:keys [collection-name vector-size distance embedding-space]
               :or   {distance :cosine}
               :as   cfg}]
  (if (false? (:reached? client-map))
    (log/warn "hive-qdrant: qdrant unreachable at connect;" collection-name
              "is not ensured, writes go to the replay queue")
    (let [writer   (deadline/write-client client-map cfg)
          space    (espace/space-for-distance embedding-space distance)
          exists?  (true? (collection-exists? client-map collection-name))
          created? (if exists?
                     (do (when space (admit-existing! client-map collection-name space))
                         false)
                     (try
                       (create-collection! writer {:name        collection-name
                                                   :vector-size vector-size
                                                   :distance    distance
                                                   :space       space})
                       true
                       (catch Throwable t
                         (when (timed-out? t) (throw (unresponsive "collection create" t)))
                         (log/debug "collection-create! soft-failed (likely already exists):"
                                    (ex-message t))
                         (when space (admit-existing! client-map collection-name space))
                         false)))]
      (ensure-payload-indexes! client-map writer collection-name
                               (true? (:payload-index-on-disk? cfg)) created?))))

(defn recorded-space
  "Boundary: IO. The EmbeddingSpace the collection CFG names is stamped with,
   or nil: a legacy collection carries no stamp, CFG names no space to check
   it against, the store was not reached, or the stamp cannot be read (which
   is logged). Never throws: it only tells a reader whose vectors these are."
  [client-map {:keys [collection-name embedding-space]}]
  (when (and embedding-space (not (false? (:reached? client-map))))
    (try
      (space/metadata->space
       (espace/collection-metadata
        (deadline/bounded client-map exists-probe-timeout-ms) collection-name))
      (catch Throwable t
        (log/warn "hive-qdrant: the embedding space of" collection-name
                  "is not known to its readers:" (ex-message t))
        nil))))
