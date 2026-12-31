(ns hive-qdrant.store
  "QdrantMemoryStore — IMemoryStore implementation backed by clj-qdrant.

   Ships writes through the circuit breaker + queue fail-soft path so an
   unreachable qdrant cluster degrades instead of erroring. Reads on an
   open circuit return queue/degraded-response with actionable tips.

   Entry shape (from hive-spi.memory.ports):
     {:id         string (uuid or timestamp-hex)
      :type       keyword|string (e.g. :decision :note :snippet)
      :content    string
      :tags       [string]
      :created-at iso-timestamp string
      :expires-at iso-timestamp string | nil
      :embedding  [float]   ;; optional — only if supports-semantic-search?
      :metadata   map       ;; arbitrary payload}

   The entry is stored as:
     - qdrant point id = (uuid from :id when uuid-shaped, else hash)
     - vector          = :embedding, else the embedder over :embed-text when
                         given, else over :content; zero-vector fallback only
                         for a slot with no embedder
     - payload         = flattened entry sans :embedding and every key named
                         embed-text, at any depth (transient: see
                         `capabilities`)

   Collection name resolves from config :collection-name, default
   \"hive_qdrant_memory\". When not connected, an in-memory fallback atom
   backs reads/writes so tests and offline dev don't need a live cluster."
  (:require [clj-qdrant.api :as q-api]
            [clj-qdrant.client :as q-client]
            [clj-qdrant.schema :as q-schema]
            [clojure.data.json :as json]
            [clojure.edn :as edn]
            [clojure.string :as str]
            [hive-spi.memory.ports :as proto]
            [hive-qdrant.circuit :as circuit]
            [hive-qdrant.deadline :as deadline]
            [hive-qdrant.failure :as failure]
            [hive-qdrant.queue :as queue]
            [taoensso.timbre :as log]
            [hive-qdrant.connect :as connect]
            [hive-qdrant.by-hash :as by-hash])
  (:import [io.qdrant.client WithPayloadSelectorFactory]
           [io.qdrant.client.grpc Points$FacetCounts Points$FacetHit Points$FacetValue
            Points$ScrollPoints]
           [java.util List UUID]))

;; =============================================================================
;; Config + state
;; =============================================================================

(def ^:const default-vector-size 384)
(def ^:const default-collection "hive_qdrant_memory")

(defn- ->uuid-id
  "Coerce a string id to UUID. Non-UUID strings get hashed to a
   deterministic UUID so qdrant's PointIdFactory accepts them."
  [id-str]
  (try
    (UUID/fromString id-str)
    (catch Throwable _
      (UUID/nameUUIDFromBytes (.getBytes (str id-str) "UTF-8")))))

(defn- generate-id
  "Timestamped entry id: yyyyMMddHHmmss-<8 hex>.

   Defined here rather than taken from the host so the published core carries
   no host dependency. Format is byte-identical to hive-mcp.memory.ids/generate-id
   and hive-milvus's local copy — ids must stay interchangeable across stores."
  []
  (let [ts  (java.time.LocalDateTime/now)
        fmt (java.time.format.DateTimeFormatter/ofPattern "yyyyMMddHHmmss")]
    (str (.format ts fmt) "-" (format "%08x" (rand-int Integer/MAX_VALUE)))))

(defn- zero-vec [n] (vec (repeat n 0.0)))

(defn- ->embed-text
  "Text handed to the embedder for an entry. Content may already be a
   serialized string (mem-crud writes JSON) or a native map (kanban/carto
   callers); either way the embedder needs one string."
  [content]
  (cond
    (nil? content)    nil
    (string? content) (when-not (str/blank? content) content)
    :else             (pr-str content)))

(def capabilities
  "What callers may rely on beyond the IMemoryStore port, declared under
   :capabilities in store-status (the hive-spi.memory.decorate contract).

   :embed-text  an entry's transient :embed-text is embedded in place of its
                :content, and is never persisted: not to a point payload, not
                to the in-memory fallback. A decorator that changes :content
                at rest (hive-knowledge's seal encrypts it) hands the store the
                text it may index this way; without it the collection would
                index ciphertext.

   :distinct-values  `distinct-values` answers every distinct value of one
                payload field with its point count, exactly, over the gRPC
                facet under the read deadline and the circuit breaker. It
                never answers a truncated list: more values than :limit
                throws :qdrant/distinct-values-truncated.

   :vectors-by-content-hash  query-entries given :content-hashes answers, in
                one round trip, at most one row per hash, each with the
                point's vector under :embedding (see `rows-by-hash`), so a
                caller can copy the vector of content it has already paid
                to embed. store-status names the vectors' width
                (:vector-size) and, when the collection is stamped, the
                space they live in (:embedding-space)."
  [:embed-text :distinct-values :vectors-by-content-hash])

(defn- transient-key?
  "True for a key that lands in the payload field \"embed-text\", or in a
   payload string as a key named embed-text. clj-qdrant's ->payload writes
   every key as `(name k)`, so a string \"embed-text\", a symbol, or a keyword
   in ANY namespace (:x/embed-text) reaches the same field the unqualified
   :embed-text would."
  [k]
  (and (or (keyword? k) (string? k) (symbol? k))
       (= "embed-text" (name k))))

(defn- strip-transient
  "X without its transient keys, at every depth: each key `transient-key?`
   names is dropped from X when X is a map, and from every map nested in X,
   through maps, sequences and sets alike.

   :embed-text is embedding input only; storing it, under whatever spelling
   of the key, would put back the plaintext a sealing decorator encrypted.
   Depth matters because clj-qdrant's ->value writes a map or set value as
   its `str`, and a sequence element by element: {:metadata {:embed-text ..}}
   or {:content {:embed-text ..}} would put the plaintext inside a payload
   string. Only the top-level unqualified :embed-text is read as embedding
   input (see `entry-embed-text`); every other one is dropped, never
   embedded.

   A map with nothing to drop comes back identical, and a collection holding
   no collection is not walked, so an :embedding vector is never rebuilt."
  [x]
  (cond
    (map? x)
    (reduce-kv (fn [m k v]
                 (if (transient-key? k)
                   (dissoc m k)
                   (let [v' (strip-transient v)]
                     (if (identical? v v') m (assoc m k v')))))
               x x)

    (and (coll? x) (some coll? x))
    (cond
      (vector? x) (mapv strip-transient x)
      (set? x)    (into (empty x) (map strip-transient) x)
      :else       (apply list (map strip-transient x)))

    :else x))

(defn- entry-embed-text
  "The text to embed for `entry`: its transient :embed-text when the caller
   gave a string one, else its :content as it is stored, transient keys
   stripped (see `->embed-text`, `strip-transient`). A given :embed-text is
   never traded for :content, not even a blank one: under a sealing
   decorator :content is ciphertext, and indexing it is what the :embed-text
   capability exists to prevent."
  [entry]
  (let [embed-text (:embed-text entry)]
    (->embed-text (if (string? embed-text)
                    embed-text
                    (strip-transient (:content entry))))))

(defn- dim-mismatch
  "Guard: qdrant fixes the vector width per collection. A vector of the wrong
   width is not a degraded answer, it is a wrong one — upserting/searching it
   writes or queries garbage. Returns an error map, or nil when the width is
   right. (Mirrors hive-milvus's :embedder/dim-mismatch.)"
  [v vector-size stage]
  (when (and vector-size (seq v) (not= (count v) vector-size))
    {:success? false
     :error    :qdrant/dim-mismatch
     :stage    stage
     :expected vector-size
     :actual   (count v)
     :message  (str "embedding dimension " (count v) " != collection vector-size "
                    vector-size " — refusing to " (name stage)
                    ". Route an embedder whose dimension matches the collection, "
                    "or recreate the collection at the embedder's dimension.")}))

(defonce ^:private unembedded-warned (atom #{}))

(defn- warn-unembedded!
  "One warn per collection: this slot writes structural (zero) vectors."
  [collection]
  (when-not (contains? @unembedded-warned collection)
    (swap! unembedded-warned conj collection)
    (log/warn "hive-qdrant: no embedder injected for collection" collection
              "— points carry placeholder vectors; semantic search is UNAVAILABLE"
              "on this slot (payload/tag reads are unaffected).")))

(defn- resolve-vector
  "The vector for one write or one search — or a loud error.

   {:vector v}         usable: explicit `:embedding`, else `(embedder text)`.
   {:error m}          an embedding lane EXISTS but produced nothing usable, or
                       the vector's width does not match the collection.
   {:no-embedder true} the slot has no embedding lane at all (kanban is
                       structurally addressed: tag/payload reads only).

   The one thing this never does is substitute a zero vector for a failed
   embed. A zero vector scores 0.0 against every other zero vector, so qdrant
   returns arbitrary points and reports success — the exact silence that hid
   this bug. Zeros are only ever written on the explicit :no-embedder path,
   where the caller has declared it does not want semantic search."
  [{:keys [embedding embedder text vector-size stage]}]
  (let [embedded (when (and (empty? embedding) (fn? embedder) (some? text))
                   (try (embedder text)
                        (catch Throwable t {::failed (or (ex-message t) (str t))})))
        v        (if (seq embedding) embedding embedded)]
    (cond
      (and (map? v) (::failed v))
      {:error {:success? false :error :qdrant/embed-failed :stage stage
               :message (::failed v)}}

      (seq v)
      (if-let [e (dim-mismatch v vector-size stage)]
        {:error e}
        {:vector (vec v)})

      (fn? embedder)
      {:error {:success? false :error :qdrant/embed-failed :stage stage
               :message (if (some? text)
                          "embedder returned no vector"
                          "nothing to embed (entry/query carries no content)")}}

      :else {:no-embedder true})))

(defn- entry->point
  "Transform an entry map + its resolved vector into a clj-qdrant point map.
   Tags are stored as a native list (qdrant keyword[] payload field) so they
   can be filtered via match-keyword conditions.

   The vector is resolved by `resolve-vector` at the call site, so this stays
   pure and no zero-vector fallback can hide inside it.

   Every write that reaches qdrant builds its point here, so this is where the
   transient :embed-text is dropped: it is never part of a payload."
  [{:keys [id] :as entry} vector]
  {:id      (->uuid-id id)
   :vector  vector
   :payload (-> entry
                strip-transient
                (dissoc :embedding)
                (update :type #(if (keyword? %) (name %) (str %)))
                (update :tags #(when (seq %) (mapv str %)))
                (->> (into {} (remove (comp nil? val)))))})

(defn- parse-content
  "Deserialize a stringified :content payload back to its native shape.
   Hive-mcp's mem-crud writes content as JSON; entries migrated from
   milvus/proximum may carry the original Clojure-printed map. Try JSON
   first, fall back to EDN, fall back to the raw string when neither
   parses. Non-string / nil content is returned untouched."
  [c]
  (cond
    (nil? c)        nil
    (not (string? c)) c
    ;; JSON object/array shape
    (and (#{\{ \[} (first c))
         (#{\" \: \, \space \] \}} (or (second c) \space)))
    (or (try (json/read-str c :key-fn keyword) (catch Throwable _ nil))
        (try (edn/read-string c)               (catch Throwable _ nil))
        c)
    ;; EDN map/vec where first inside char is `:` keyword start
    (#{\{ \[} (first c))
    (or (try (edn/read-string c)               (catch Throwable _ nil))
        (try (json/read-str c :key-fn keyword) (catch Throwable _ nil))
        c)
    :else c))

(defn- point->entry
  "Extract a clj-qdrant point->map (already-decoded payload) back to entry shape.

   ID resolution: prefer the payload's own :id (the entry's
   stable identifier — e.g. timestamp `20260401224103-05eb4b95`)
   over the qdrant point UUID. The qdrant point id is a deterministic
   UUID hash of the original (see `->uuid-id`); surfacing it would
   break move/delete-by-id flows that look up entries by their
   original timestamp string. Only fall back to the qdrant UUID
   when the payload has no :id (defensive default).

   Content deserialization: qdrant payloads store :content as a
   serialized string (JSON from hive-mcp's add-entry, EDN from
   migrations of Clojure-printed content). Parse it back to a map
   on read so kanban-side predicates (`kanban-task-type?`, status
   readers) see structured content without round-tripping the
   string in caller code.

   Tolerates nil/absent :content — callers (e.g. query-entries with payload
   projection) may request a subset of payload fields that excludes :content,
   in which case the returned entry simply has no :content key.

   A point written before this store honoured :embed-text may still carry
   one in its payload, top-level or inside a serialized :content; it is
   dropped here, after :content is parsed so the strip reaches into it, so
   no read surfaces it and no read-merge-write (update-entry!) embeds or
   stores it again."
  [{:keys [id payload]}]
  (let [base    (or payload {})
        with-id (cond-> base
                  (and id (not (:id base))) (assoc :id id))]
    (strip-transient
     (if (contains? with-id :content)
       (update with-id :content parse-content)
       with-id))))

(defn- apply-order-by
  "Sort `entries` by `order-by` tuple `[field direction]`. `field` is a
   keyword on the entry map (e.g. :created). `direction` is :asc or :desc.
   No-op when `order-by` is nil. Qdrant's scroll-points lacks a server-side
   ORDER BY, so callers must over-fetch via :limit to cover the desired top-N."
  [entries order-by]
  (if-let [[field direction] order-by]
    (let [cmp (if (= direction :desc)
                #(compare %2 %1)
                compare)]
      (vec (sort-by field cmp entries)))
    entries))

;; =============================================================================
;; Connection wrapper
;; =============================================================================

(def ^:private open-client! connect/open!)

(defn- ensure-collection!
  "`connect/ensure-collection!` with the store's defaults under CFG."
  [client-map cfg]
  (connect/ensure-collection!
   client-map
   (merge {:collection-name default-collection :vector-size default-vector-size}
          (into {} (filter (comp some? val)) cfg))))

;; =============================================================================
;; Resilient wrapper — circuit + queue
;; =============================================================================

(declare resilient-now)

(defn- resilient
  "Run (thunk) under the circuit breaker. On success, record-success!
   and return the value. On failure, classify + record-failure!. If
   queue-op is provided and failure is transient, enqueue for replay.

   A queue-op whose entry still has an older write waiting for replay is
   queued behind it and not run: run now, it would land first and the older
   op, replayed later, would overwrite it."
  ([thunk] (resilient thunk nil))
  ([thunk queue-op]
   (if-let [queued (some-> queue-op queue/enqueue-behind-pending!)]
     queued
     (resilient-now thunk queue-op))))

(defn- resilient-now
  ([thunk queue-op]
   (if-let [gate (circuit/check)]
     ;; circuit open — fail-soft
     (if queue-op
       (queue/enqueue! queue-op)
       gate)
     (try
       (let [result (thunk)]
         (circuit/record-success!)
         result)
       (catch Throwable t
         (circuit/record-failure!)
         (let [f (failure/classify t)]
           (if (and queue-op (failure/transient? f))
             (queue/enqueue! queue-op)
             (failure/->legacy-map f))))))))

(defn- read-failure?
  "True when a read answered one of `resilient`'s failure maps instead of an
   entry: the open circuit's gate ({:error :circuit-open}) or a classified
   failure ({:errors [..]}). Both carry :success? false and no :id; every
   entry a read returns carries its :id. `:reconnecting?` on the map says
   whether the failure is expected to heal."
  [x]
  (and (map? x) (false? (:success? x)) (not (contains? x :id))))

;; =============================================================================
;; Fallback in-memory store (used when not connected)
;; =============================================================================

(defn- empty-fallback [] {:entries {}})

;; ── query-entries helpers (SLAP-stratified, railway-oriented) ────────
;;
;; Layered by intent (Onion / CPPB):
;;   • Utility   — defensive coercion (`->type-token`, `->project-id-list`)
;;   • Mechanism — pure data assembly (`build-must-keyword`,
;;                 `build-payload-keys`, `exclude-tagged`,
;;                 `points->ordered-entries`)
;;   • Boundary  — IO seam (`scroll-collection!`, `query-fallback!`)
;;
;; The defrecord method itself stays at the Intent level: a single threaded
;; pipeline. No mixed abstraction levels, no nested let-soup.

(defn- ->type-token
  "Utility: coerce :type opt to qdrant must-keyword token list.
   Handles keyword|string. Returns nil when input is nil so callers can
   omit the filter clause via `some?`."
  [t]
  (when (some? t)
    [(if (keyword? t) (name t) (str t))]))

(defn- ->project-id-list
  "Utility: HCR project-scope reconciliation.
   Plural `:project-ids` wins over singular `:project-id` — descendant
   aggregation needs OR-over-list, and qdrant `must-keyword` on a list
   is OR semantics. Returns nil when neither is supplied so the caller
   omits the filter clause."
  [project-id project-ids]
  (cond
    (seq project-ids)  (mapv str project-ids)
    (some? project-id) [(str project-id)]
    :else              nil))

(defn- build-must-keyword
  "Mechanism: pure opts → qdrant must-keyword filter map.

   Returns a map shaped for `q-api/->filter` consumption:

     {:must-keyword   {:tags [...] :type [...]}    ; AND-of-values per field
      :must-match-any {:project-id [...]}}         ; OR-of-values on field

   `:project-id` is single-valued on each entry, so multi-scope HCR queries
   need MatchAny (OR) semantics via `must-match-any`. Tag filters keep
   AND-of-values semantics: callers asking for tags = [\"kanban\" \"todo\"]
   expect entries carrying BOTH tags. Empty filter (`{}` under each key)
   means match-all on that branch. Each clause is opt-in via predicate so
   partial filters compose without dummy values."
  [{:keys [type tags project-id project-ids]}]
  (let [pid-list (->project-id-list project-id project-ids)
        and-keys (cond-> {}
                   (seq tags)   (assoc :tags (mapv str tags))
                   (some? type) (assoc :type (->type-token type)))
        any-keys (cond-> {}
                   (some? pid-list) (assoc :project-id pid-list))]
    (cond-> {}
      (seq and-keys) (assoc :must-keyword and-keys)
      (seq any-keys) (assoc :must-match-any any-keys))))

(defn- build-payload-keys
  "Mechanism: pure opts → server-side payload projection list.
   Always projects kanban hot-path keys (id, content-hash, expires) so
   move/delete/dedupe paths work without :include-content?. The full
   :content payload is opt-in to keep response size bounded.

   :output-fields replaces that default with \"id\" plus the named fields,
   and keeps \"tags\" when :exclude-tags needs it client-side."
  [{:keys [include-content? output-fields exclude-tags]}]
  (if (seq output-fields)
    (cond-> (into ["id"] (comp (map name) (remove #{"id"}) (distinct)) output-fields)
      (and (seq exclude-tags) (not-any? #{"tags"} (map name output-fields))) (conj "tags"))
    (cond-> ["id" "type" "tags" "project-id"
             "duration" "created-at" "created"
             "updated" "content-hash" "expires"]
      include-content? (conj "content"))))

(defn- exclude-tagged
  "Mechanism: pure — drop points whose tags intersect any `exclude-tags`.
   Applied client-side because qdrant lacks negative multi-keyword on
   indexed-list fields without extra config."
  [points exclude-tags]
  (let [excluded (set (map str (or exclude-tags [])))]
    (if (empty? excluded)
      points
      (remove (fn [p]
                (boolean (some excluded (set (get-in p [:payload :tags])))))
              points))))

(defn- points->ordered-entries
  "Mechanism: pure — decode qdrant points to entries and apply :order-by."
  [points order-by]
  (-> (mapv point->entry points)
      (apply-order-by order-by)))

(defn- scroll-collection!
  "Boundary: IO — scroll qdrant with prepared filter + payload projection.
   `filter-opts` is the map shape consumed by `q-api/->filter`:
   `{:must-keyword {...} :must-match-any {...}}`.
   Returns the raw response (`:points` is the relevant key downstream)."
  [client collection-name limit filter-opts payload-keys]
  (q-api/scroll-points client
                       :collection collection-name
                       :limit (int limit)
                       :filter (q-api/->filter filter-opts)
                       :payload-includes payload-keys))

(defn- query-fallback!
  "Boundary: IO — in-memory fallback when no qdrant client is connected.
   Linear take over :entries so degraded mode still satisfies the protocol
   contract (returns ordered seq up to :limit)."
  [fallback-atom limit order-by]
  (-> (->> (:entries @fallback-atom) vals (take limit) vec)
      (apply-order-by order-by)))

;; =============================================================================
;; Store record
;; =============================================================================

(declare rows-by-hash write-on-stored-vector!)

(defn- health-report
  "Health of a store whose connected flag is CONNECTED? and whose client-map
   is CLIENT-MAP, for collection COLLECTION. Healthy only when connected AND
   the collection exists: a reachable qdrant with no collection is not usable.
   :errors names why it is not healthy."
  [connected? client-map collection]
  (let [unreached? (false? (:reached? client-map))
        exists?    (when (and connected? client-map (not unreached?))
                     (connect/collection-exists? client-map collection))
        healthy?   (boolean (and connected? (true? exists?)))
        errors     (cond
                     (not connected?)  ["Not connected"]
                     (nil? client-map) ["No client"]
                     unreached?        ["qdrant unreachable"]
                     (nil? exists?)    ["exists probe failed"]
                     (false? exists?)  ["Collection does not exist"]
                     :else             [])]
    {:healthy?   healthy?
     :status     (if healthy? :ok :down)
     :backend    "qdrant"
     :collection collection
     :errors     errors
     :circuit    (:state (circuit/state))}))

(defrecord QdrantMemoryStore
  [config client-atom fallback-atom connected?-atom]

  proto/IMemoryStore

  ;; ---- Connection lifecycle ------------------------------------------------

  (connect! [_this cfg]
    (try
      (let [resolved (merge config cfg)
            client   (open-client! resolved)]
        (let [indexes (try (ensure-collection! client resolved)
                           (catch Throwable t
                             (try (q-client/close! client) (catch Throwable _ nil))
                             (throw t)))]
          (reset! client-atom (assoc client :recorded-space (connect/recorded-space client resolved)))
          (reset! connected?-atom true)
          (circuit/force-reset!)
          (log/info "hive-qdrant.store connected" {:host (:host resolved)
                                                    :port (:port resolved)})
          (cond-> {:success? true :errors [] :backend "qdrant"}
            (map? indexes) (assoc :payload-indexes indexes))))
      (catch Throwable t
        (log/warn "hive-qdrant.store connect! failed:" (ex-message t))
        (reset! connected?-atom false)
        {:success? false :errors [(ex-message t)] :backend "qdrant"})))

  (disconnect! [_this]
    (when-let [c @client-atom]
      (try (q-client/close! c) (catch Throwable _ nil)))
    (reset! client-atom nil)
    (reset! connected?-atom false)
    nil)

  (connected? [_this] (boolean @connected?-atom))

  (health-check [_this]
    (health-report (boolean @connected?-atom)
                   @client-atom
                   (:collection-name config default-collection)))

  ;; ---- CRUD ----------------------------------------------------------------

  (add-entry! [_this entry]
    ;; Generate a stable timestamp+hex id when the caller didn't supply
    ;; one. Mirrors hive-milvus's behaviour (`(or (:id entry)
    ;; (generate-id))` in record/entry->record-pure). Without this,
    ;; fresh writes via the host's mem-crud get a nil id back, tripping
    ;; the contract guard in `crud.write/do-add!`. Migration entries
    ;; already carry ids; ad-hoc writes (kanban create) do not.
    ;;
    ;; :embed-text (the `capabilities` contract): a string one is embedded
    ;; in place of :content, and neither the point payload nor the fallback
    ;; ever stores it.
    (let [entry-id (or (:id entry) (generate-id))
          entry+id (assoc entry :id entry-id)]
      (resilient
       (fn []
         (if-let [c @client-atom]
           (let [vs   (:vector-size config default-vector-size)
                 coll (:collection-name config default-collection)
                 rv   (resolve-vector {:embedding   (:embedding entry+id)
                                       :embedder    (:embedder config)
                                       :text        (entry-embed-text entry+id)
                                       :vector-size vs
                                       :stage       :write})]
             (if-let [e (:error rv)]
               ;; A slot WITH an embedding lane that cannot embed must not
               ;; write a placeholder — that is how 116k unrankable zero
               ;; vectors got into carto-snippets. Fail loud; the caller's
               ;; `(string? raw-id)` guard turns this into a visible error.
               (do (log/warn "hive-qdrant add-entry! refused:" (:message e)
                             {:id entry-id :collection coll})
                   e)
               (let [v     (or (:vector rv)
                               (do (warn-unembedded! coll) (zero-vec vs)))
                     point (entry->point entry+id v)]
                 (q-api/upsert-points (deadline/write-client c config) :collection coll :points [point])
                 ;; Contract: return the id string (not the {:success? true ...} map)
                 ;; — matches hive-milvus/hive-chroma so the crud write path's
                 ;; `(string? raw-id)` guard accepts the result.
                 entry-id)))
           ;; fallback in-memory: the entry, never its :embed-text
           (do (swap! fallback-atom assoc-in [:entries entry-id] (strip-transient entry+id))
               entry-id)))
       ;; The queued op keeps :embed-text. The queue lives in RAM only, and
       ;; its replay runs back through add-entry!, which must embed that text
       ;; and not the (possibly sealed) :content.
       {:op :add-entry! :id entry-id :args [entry+id] :collection (:collection-name config default-collection)})))

  (get-entry [_this id]
    ;; q-api/get-points returns RAW protobuf points; the clj-qdrant
    ;; `point->map` decoder must run before our `point->entry` shape
    ;; conversion. Without it, destructure on `{:keys [id payload]}`
    ;; in `point->entry` yields nil for both fields, returning an
    ;; entry stripped of tags/content — invisible to `kanban-entry?`
    ;; predicate and surfacing as a misleading "Entry not found" on
    ;; move/delete. `query-entries` doesn't suffer this because
    ;; `scroll-points` already decodes server-side.
    (resilient
     (fn []
       (if-let [c @client-atom]
         (let [res (q-api/get-points (deadline/read-client c config)
                                     :collection (:collection-name config default-collection)
                                     :ids [(->uuid-id id)])]
           (some-> (first (:points res)) q-api/point->map point->entry (assoc :id id)))
         (get-in @fallback-atom [:entries id])))))

  (update-entry! [this id updates]
    ;; Merge onto the entry as stored, never onto a read that failed. With the
    ;; circuit open get-entry answers the circuit's failure map; merging it
    ;; and queueing the result made the replay overwrite the entry with that
    ;; map, its :content and :tags lost. So an entry that cannot be read now
    ;; queues the UPDATES ALONE: the replay runs update-entry! again, reads
    ;; the real entry, and merges there (queue/coalesce folds it, in queue
    ;; order, with every other op on the id). A failure that will not heal
    ;; (fatal, :reconnecting? false) comes back as is, nothing queued. An
    ;; unknown id answers nil, as the SPI stub and hive-milvus do: nothing is
    ;; minted from the updates alone.
    ;;
    ;; A transient :embed-text in `updates` rides the merge into add-entry!,
    ;; which embeds it in place of :content and never stores it. `existing`
    ;; carries none (reads drop it), so updates without one embed :content
    ;; exactly as before: the new :content when given, else the stored one.
    ;;
    ;; An older write of this entry still waiting for replay goes first: the
    ;; updates queue behind it, as they do when the read fails.
    (let [queue-op {:op :update-entry! :id id :args [id updates]
                    :collection (:collection-name config default-collection)}]
      (or (queue/enqueue-behind-pending! queue-op)
          (let [existing (proto/get-entry this id)]
            (cond
              (nil? existing)
              (do (log/debug "hive-qdrant update-entry!: no entry" {:id id})
                  nil)

              (read-failure? existing)
              (if (:reconnecting? existing)
                (queue/enqueue! queue-op)
                existing)

              :else
              (let [merged (-> (merge existing updates {:id id})
                               (dissoc :embedding-stale))
                    r      (proto/add-entry! this merged)]
                (cond
                  (string? r)
                  (strip-transient merged)

                  ;; an update that leaves no text to embed stays refused:
                  ;; the embedder did not fail, the content would be blanked
                  (and (:keep-vector-on-embed-failure? config)
                       (= :qdrant/embed-failed (:error r))
                       (some? (entry-embed-text merged)))
                  (write-on-stored-vector! this merged r queue-op)

                  :else r)))))))

  (delete-entry! [_this id]
    (resilient
     (fn []
       (if-let [c @client-atom]
         (do (q-api/delete-points (deadline/write-client c config) :collection (:collection-name config default-collection) :ids [(->uuid-id id)])
             true)
         (do (swap! fallback-atom update :entries dissoc id)
             true)))
     {:op :delete-entry! :id id :args [id] :collection (:collection-name config default-collection)}))

  (query-entries
    ;; Intent layer (SLAP): single-pipeline orchestration.
    ;; Stratified-design layers — Boundary (scroll/fallback), Mechanism
    ;; (filter/projection/decode), Utility (coercion) — live as private
    ;; defns above the defrecord. The method body only chooses live vs
    ;; fallback and threads decoded data through the pure pipeline.
    ;; :content-hashes is another question (one row per hash, with its
    ;; vector) and takes none of the other filters: see `rows-by-hash`.
    [_this {:keys [exclude-tags limit order-by content-hashes] :or {limit 100} :as opts}]
    (let [collection-name (:collection-name config default-collection)
          c               @client-atom]
      (cond
        (and content-hashes c)
        (resilient #(rows-by-hash (deadline/read-client c config) collection-name opts))

        ;; the fallback holds no vectors
        content-hashes []

        c
        (resilient
         (fn []
           (-> (scroll-collection! (deadline/read-client c config) collection-name limit
                                   (build-must-keyword opts)
                                   (build-payload-keys opts))
               :points
               (exclude-tagged exclude-tags)
               (points->ordered-entries order-by))))

        :else (query-fallback! fallback-atom limit order-by))))

  ;; ---- Semantic search -----------------------------------------------------

  (search-similar [_this query-text {:keys [limit embedding exclude-tags]
                                     :or   {limit 10}
                                     :as   opts}]
    (resilient
     (fn []
       (if-let [c @client-atom]
         (let [vs (:vector-size config default-vector-size)
               rv (resolve-vector {:embedding   embedding
                                   :embedder    (:embedder config)
                                   :text        (->embed-text query-text)
                                   :vector-size vs
                                   :stage       :search})]
           (cond
             (:error rv) (:error rv)

             ;; No embedding lane => there is no semantic search on this slot.
             ;; Saying so is the whole point: the previous zero-vector query
             ;; returned arbitrary points at score 0.0 and reported :success?.
             (:no-embedder rv)
             {:success? false
              :error    :qdrant/no-embedder
              :count    0
              :results  []
              :message  (str "no embedder configured for collection "
                             (:collection-name config default-collection)
                             " — semantic search unavailable on this slot")}

             :else
             (let [r    (q-api/search-points
                         (deadline/search-client c config)
                         :collection (:collection-name config default-collection)
                         :vector (:vector rv)
                         :limit limit
                         ;; :project-ids / :type were silently discarded before —
                         ;; even a working vector search returned cross-project
                         ;; hits. Same filter builder query-entries uses.
                         :filter (q-api/->filter (build-must-keyword opts))
                         :with-payload? true)
                   ;; search-points hands back DECODED {:id :payload :score}
                   ;; maps. Shaping them to entries here is what lets
                   ;; granular/normalize-semantic take its (map? row) branch and
                   ;; recover :qn/:tags/:content — raw ScoredPoints degraded to
                   ;; :opaque rows that semantic-grep's (filter :qn) then dropped.
                   rows (-> (:results r)
                            (exclude-tagged exclude-tags)
                            (->> (mapv (fn [p]
                                         (assoc (point->entry p) :score (:score p))))))]
               {:success? true :count (count rows) :results rows})))
         {:success? true :count 0 :results []}))))

  (supports-semantic-search? [_this]
    ;; Honest capability: true iff a real embedder is wired. Hardcoding `true`
    ;; while every vector was zeros is what made the broken lane look healthy.
    (boolean (fn? (:embedder config))))

  ;; ---- Expiration ----------------------------------------------------------

  (cleanup-expired! [_this]
    ;; No scroll yet — report no-op.
    {:success? true :deleted 0})

  (entries-expiring-soon [_this _days _opts] [])

  ;; ---- Duplicate detection -------------------------------------------------

  (find-duplicate [_this type content-hash {:keys [project-id]}]
    ;; Server-side scroll on indexed :content-hash payload (idx created in
    ;; ensure-payload-indexes!). Without this, every cartography rescan saw
    ;; every form as new — fresh ids → orphaned qdrant points → KG edges
    ;; pointing at stale UUIDs (kanban 20260503210515-306bfe41).
    ;;
    ;; Read-only + idempotent — never queues, never throws. On scroll failure
    ;; (transport, schema mismatch) returns nil so callers fall through to
    ;; fresh-insert; the worst case degrades to pre-fix behaviour.
    (if-let [c @client-atom]
      (try
        (let [and-keys (cond-> {:content-hash [(str content-hash)]}
                         (some? type) (assoc :type (->type-token type)))
              ;; Singleton :project-id can ride the same MatchAny path —
              ;; a single-element OR-list is equivalent to the legacy
              ;; per-value matchKeyword loop and keeps semantics uniform.
              any-keys (cond-> {}
                         (some? project-id) (assoc :project-id [(str project-id)]))
              filter-opts (cond-> {:must-keyword and-keys}
                            (seq any-keys) (assoc :must-match-any any-keys))
              resp         (scroll-collection!
                            (deadline/read-client c config)
                            (:collection-name config default-collection)
                            1
                            filter-opts
                            ["id" "type" "tags" "project-id" "content-hash"])]
          (some-> (first (:points resp)) point->entry))
        (catch Throwable t
          (log/debug "find-duplicate scroll failed; returning nil:" (ex-message t))
          nil))
      ;; Fallback in-memory mode: linear scan.
      (first
       (filter #(= content-hash (:content-hash %))
               (vals (:entries @fallback-atom))))))

  ;; ---- Store management ----------------------------------------------------

  (store-status [_this]
    (let [space (:recorded-space @client-atom)]
      (cond-> {:backend         "qdrant"
               :connected?      (boolean @connected?-atom)
               :collection-name (:collection-name config default-collection)
               :vector-size     (:vector-size config default-vector-size)
               :circuit         (:state (circuit/state))
               :queue           (queue/stats)
               :capabilities    capabilities}
        space (assoc :embedding-space space))))

  (reset-store! [_this]
    (reset! fallback-atom (empty-fallback))
    (when-let [c @client-atom]
      (try
        (q-schema/collection-recreate! c
                                       {:name        (:collection-name config default-collection)
                                        :vector-size (:vector-size config default-vector-size)
                                        :distance    :cosine})
        (catch Throwable t
          (log/warn "reset-store! recreate failed:" (ex-message t)))))
    {:success? true}))

;; =============================================================================
;; IMemoryStoreBatchDelete — one points-delete for an id list
;; =============================================================================
;;
;; Resolved by name: hive-spi builds without the port load this namespace
;; unchanged. The live branch sends ONE points-delete carrying every id, under
;; the same circuit as delete-entry!. When that round trip fails, each id
;; falls back to delete-entry!, which classifies and queues it for replay
;; exactly as a single delete would, so a batch never loses a delete the
;; single path would have kept.

(def ^:private proto-batch-delete
  (some-> (ns-resolve 'hive-spi.memory.ports 'IMemoryStoreBatchDelete) deref))

(defn- delete-batch!
  "One delete-entry! result per distinct id of IDS, in first-seen order."
  [{:keys [config client-atom fallback-atom] :as this} ids]
  (let [ids (into [] (comp (remove nil?) (distinct)) ids)]
    (cond
      (empty? ids) []

      (nil? @client-atom)
      (do (swap! fallback-atom update :entries #(apply dissoc % ids))
          (mapv (constantly true) ids))

      :else
      (let [r (resilient
               (fn []
                 (q-api/delete-points (deadline/write-client @client-atom config)
                                      :collection (:collection-name config default-collection)
                                      :ids (mapv ->uuid-id ids))
                 true))]
        (if (true? r)
          (mapv (constantly true) ids)
          (mapv #(proto/delete-entry! this %) ids))))))

(when proto-batch-delete
  (extend QdrantMemoryStore
    proto-batch-delete
    {:delete-entries! delete-batch!}))

(extend-protocol proto/IMemoryStoreBatch
  QdrantMemoryStore
  (get-entries [this ids]
    ;; One retrieve round-trip for the whole id list. Same decode path as
    ;; get-entry (raw protobuf -> point->map -> point->entry); the payload's
    ;; own :id wins over the point UUID, so callers can index by :id.
    (let [ids (vec (distinct (remove nil? ids)))]
      (if (empty? ids)
        []
        (resilient
         (fn []
           (if-let [c @(:client-atom this)]
             (let [res (q-api/get-points (deadline/read-client c (:config this))
                                         :collection (:collection-name (:config this) default-collection)
                                         :ids (mapv ->uuid-id ids))]
               (into [] (keep #(some-> % q-api/point->map point->entry)) (:points res)))
             (into [] (keep #(get-in @(:fallback-atom this) [:entries %])) ids))))))))

;; =============================================================================
;; IMemoryStoreLiveness — cross-store resilience seam
;; =============================================================================
;;
;; Qdrant resilience model differs from Milvus: passive circuit-breaker +
;; in-memory fallback rather than an active heal loop. The protocol
;; implementation here is a thin adapter:
;;
;; -probe!            — true iff connected?-atom is set; no real RPC. Cheap
;;                      and accurate for qdrant since `connect!` flips the
;;                      flag based on a successful schema check.
;; -kick-reconnect!   — close existing client, attempt reconnect via the
;;                      stored `config`. Idempotent: re-running connect!
;;                      with the same config is a no-op when already up.
;; -await-reconnect!  — poll `connected?-atom` up to budget-ms, 100ms cadence.
;;
;; The fallback-atom path means qdrant degrades gracefully under load even
;; without a heal loop; the protocol seam is here primarily so the
;; resilience layer can drive recovery on transient transport failures
;; (NAT idle-timeout, ingress flap) without importing qdrant internals.

(extend-protocol proto/IMemoryStoreLiveness
  QdrantMemoryStore
  (-probe! [this]
    (boolean @(:connected?-atom this)))
  (-kick-reconnect! [this]
    (proto/disconnect! this)
    (try
      (proto/connect! this (:config this))
      (catch Throwable t
        (log/warn "qdrant kick-reconnect! connect attempt failed:" (ex-message t))))
    nil)
  (-await-reconnect! [this budget-ms]
    (let [deadline (+ (System/currentTimeMillis) budget-ms)
          a (:connected?-atom this)]
      (loop []
        (cond
          @a true
          (>= (System/currentTimeMillis) deadline) (boolean @a)
          :else (do (Thread/sleep 100) (recur)))))))

;; =============================================================================
;; Factory
;; =============================================================================

(defn- float-list->vec
  "A java float list as a vector, or nil when it is empty."
  [xs]
  (some-> xs vec not-empty))

(defn- retrieved-vector
  "The stored vector of a raw RetrievedPoint or ScoredPoint as a float
   vector, or nil when the point carries none.

   qdrant answers a retrieve with the vector on VectorOutput's `dense` field
   and leaves the deprecated `data` field empty (probed on qdrant 1.17.1), so
   dense is read first and data is the fallback for a server that still fills
   it. Reading data alone found no vector on a real server, ever, and sent
   every metadata write down the re-embedding path.

   Reflective on purpose, and each field under its own guard: the java
   client's VectorsOutput shape has moved between releases, a client without
   `hasDense` must still reach the data fallback, and a nil here routes the
   caller to the re-embedding path rather than to a wrong write."
  [point]
  (when-let [vo (try (some-> point .getVectors .getVector)
                     (catch Throwable _ nil))]
    (or (try (when (.hasDense vo) (float-list->vec (.. vo getDense getDataList)))
             (catch Throwable _ nil))
        (try (float-list->vec (.getDataList vo))
             (catch Throwable _ nil)))))

(defn- write-on-stored-vector!
  "Write ENTRY, whose embed failed with REFUSAL, onto the vector its point
   already carries, marked :embedding-stale so a reader can tell the vector
   describes an older text. Answers the entry as written; REFUSAL when the
   point carries no vector; queues QUEUE-OP on a transient transport failure,
   as any write does. For slots with :keep-vector-on-embed-failure? only."
  [{:keys [client-atom config]} entry refusal queue-op]
  (resilient
   (fn []
     (let [c    @client-atom
           coll (:collection-name config default-collection)
           v    (some-> c
                        (deadline/read-client config)
                        (q-api/get-points :collection coll :ids [(->uuid-id (:id entry))])
                        :points first retrieved-vector)]
       (if v
         (let [stale (assoc (strip-transient entry) :embedding-stale true)]
           (log/warn "hive-qdrant update-entry!: embed failed, stored vector kept:"
                     (:message refusal) {:id (:id entry) :collection coll})
           (q-api/upsert-points (deadline/write-client c config)
                                :collection coll :points [(entry->point stale v)])
           stale)
         refusal)))
   queue-op))

(defn- rows-by-hash
  "Boundary: IO. What query-entries answers for :content-hashes: at most one
   entry per hash of OPTS, projected as any query is, always with its
   :content-hash and with the point's vector under :embedding. Which of a
   hash's points answers is qdrant's choice."
  [client collection-name {:keys [content-hashes] :as opts}]
  (into []
        (keep (fn [point]
                (when-let [v (retrieved-vector point)]
                  (assoc (point->entry (q-api/point->map point)) :embedding v))))
        (by-hash/points! client collection-name content-hashes
                         (distinct (conj (build-payload-keys opts) "content-hash")))))

(defn- re-embeds?
  "True when `updates` changes what the point's vector is computed from: its
   :content, or a string :embed-text asking for a new vector (see
   `entry-embed-text`). The vector is a function of that text alone, so
   :type and every other field are metadata, written onto the stored vector
   (as hive-milvus's update-fields-keep-embedding! does for :type too)."
  [updates]
  (or (contains? updates :content)
      (string? (:embed-text updates))))

(extend-protocol proto/IMemoryStoreMetadataWrite
  QdrantMemoryStore
  (update-metadata! [this id updates]
    ;; A metadata write must not re-run the embedder: read the point WITH its
    ;; vector, merge onto the RAW payload (never the decoded entry, whose
    ;; :content has been parsed and would be written back reshaped), and
    ;; upsert the same vector. Only updates that change the embedded text
    ;; (`re-embeds?`: :content, a string :embed-text) go through
    ;; update-entry!, which embeds; a :type change keeps the vector.
    ;;
    ;; Both re-embedding exits (those fields, or a point whose vector did not
    ;; decode) embed a transient :embed-text in `updates` when one is given.
    ;; Without one they embed the stored :content: this method cannot see the
    ;; text a sealing decorator would supply, and hive-knowledge's seal drops
    ;; :embed-text from metadata writes, so a sealed caller must send :content
    ;; changes through update-entry!, where it supplies one.
    (if (re-embeds? updates)
      (proto/update-entry! this id updates)
      (let [client-atom   (:client-atom this)
            fallback-atom (:fallback-atom this)
            config        (:config this)]
        (resilient
         (fn []
           (if-let [c @client-atom]
             (let [coll (:collection-name config default-collection)
                   res  (q-api/get-points (deadline/read-client c config) :collection coll :ids [(->uuid-id id)])
                   rp   (first (:points res))
                   v    (some-> rp retrieved-vector)]
               (when rp
                 (if v
                   ;; The merge drops every transient key: a non-string
                   ;; :embed-text or another spelling of it in `updates`, and
                   ;; the one a point written before :embed-text was honoured
                   ;; may carry in its raw payload.
                   (let [payload (:payload (q-api/point->map rp))
                         merged  (strip-transient (merge payload updates {:id id}))]
                     (q-api/upsert-points (deadline/write-client c config) :collection coll :points [(entry->point merged v)])
                     merged)
                   ;; No vector came back: the honest write is the embedding one.
                   (proto/update-entry! this id updates))))
             (when-let [existing (get-in @fallback-atom [:entries id])]
               (let [merged (strip-transient (merge existing updates {:id id}))]
                 (swap! fallback-atom assoc-in [:entries id] merged)
                 merged)))))))))

(defn- expired-at?
  "Mechanism: pure — true when `expires` names an instant before `now`. A
   blank or unparsable value is not expired."
  [expires ^java.time.Instant now]
  (when (and (string? expires) (not (str/blank? expires)))
    (when-let [at (or (try (.toInstant (java.time.ZonedDateTime/parse expires)) (catch Exception _ nil))
                      (try (java.time.Instant/parse expires) (catch Exception _ nil)))]
      (.isBefore ^java.time.Instant at now))))

(def ^:private scan-attempts 5)

(def ^:private scan-page-size
  "Points per scroll RPC of `scan-ids!`. Each page is its own gRPC call under
   the read deadline, so a large collection is never one unbounded response."
  512)

(def ^:private scan-backoff-base-ms 250)
(def ^:private scan-backoff-cap-ms 8000)

(defn- drift-backoff-ms
  "Mechanism: pure — how long to wait after the Nth (1-based) scroll that
   disagreed with the count: base * 2^(n-1), capped. A collection that is
   being written to needs room to settle, so each retry waits twice as long
   as the last instead of hammering it at a fixed rate."
  [n]
  (min scan-backoff-cap-ms
       (* scan-backoff-base-ms (bit-shift-left 1 (min 20 (max 0 (dec (long n))))))))

(defn- within-drift?
  "Mechanism: pure — true when SCROLLED lies between the counts taken
   BEFORE and AFTER a scroll. A collection being written moves while it is
   read, so an id-ordered paged scroll of it may see some of the points that
   came or went meanwhile, never fewer than were there throughout (min) nor
   more than were ever there (max). Outside that band the scroll lost or
   doubled points."
  [before after scrolled]
  (<= (min before after) scrolled (max before after)))

(defn- stable-scroll
  "Mechanism: over `count!`, `scroll!` and `sleep!` — points from a scroll
   checked against a count before it and a count after it.

   A scroll both counts agree with is the whole collection and is answered
   at once. One that disagrees is read again after a growing pause (see
   `drift-backoff-ms`). When the attempts run out, a collection that never
   stood still is answered with the last scroll if it is `within-drift?` of
   its counts: a live collection under steady writes never holds still, and
   its id-ordered snapshot is the honest answer. A scroll outside that band
   raises, so a lossy scroll never passes for the whole collection."
  ([count! scroll! attempts]
   (stable-scroll count! scroll! attempts #(Thread/sleep (long %))))
  ([count! scroll! attempts sleep!]
   (loop [n 1]
     (let [before   (long (count!))
           points   (scroll!)
           after    (long (count!))
           scrolled (count points)]
       (cond
         (= before after scrolled) points
         (< n attempts)            (do (sleep! (drift-backoff-ms n)) (recur (inc n)))
         (and (not= before after)
              (within-drift? before after scrolled))
         (do (log/warn "hive-qdrant: scan-ids answered a drifting snapshot"
                       {:attempts n :before before :after after :scrolled scrolled})
             points)
         :else
         (throw (ex-info "qdrant scroll never matched the collection's exact count"
                         {:attempts n :before before :after after :scrolled scrolled})))))))

(defn- page-through
  "Mechanism: pure over `fetch!` — every point of a paged scroll.
   FETCH! is (fn [offset]) -> {:points [..] :next-offset id-or-nil}, called
   with nil for the first page. Stops at the first page with no next offset
   or no points. An offset that does not advance would loop forever, so it
   raises."
  [fetch!]
  (loop [offset nil
         acc    []]
    (let [{:keys [points next-offset]} (fetch! offset)
          acc' (into acc points)]
      (cond
        (not (and next-offset (seq points))) acc'
        (= next-offset offset)               (throw (ex-info "qdrant scroll offset did not advance"
                                                             {:offset offset :scrolled (count acc')}))
        :else                                (recur next-offset acc')))))

(defn- scroll-page!
  "Boundary: IO — one page of at most `scan-page-size` points from OFFSET
   (nil for the first), carrying only the payload fields in FIELDS. CLIENT is
   the read view, so the call is reflective."
  [client collection-name offset fields]
  (let [qc (:client client)
        b  (-> (Points$ScrollPoints/newBuilder)
               (.setCollectionName ^String collection-name)
               (.setLimit (int scan-page-size))
               (.setWithPayload (WithPayloadSelectorFactory/include ^List (vec fields))))
        _  (when offset (.setOffset b offset))
        resp (.get (.scrollAsync qc (.build b)))]
    {:points      (mapv q-api/point->map (.getResultList resp))
     :next-offset (when (.hasNextPageOffset resp) (.getNextPageOffset resp))}))

(defn- scan-ids!
  "Boundary: IO — every entry id in the collection, each once, from a paged
   scroll that agrees with qdrant's exact count (see `stable-scroll`).

   CLIENT is the read view the caller built (`deadline/read-client`), so the
   count is called reflectively: a QdrantClient hint would reject the view."
  [client collection-name include-expired?]
  (let [qc     (:client client)
        points (stable-scroll
                #(.get (.countAsync qc ^String collection-name nil true))
                #(page-through (fn [offset]
                                 (scroll-page! client collection-name offset ["id" "expires"])))
                scan-attempts)
        now    (java.time.Instant/now)]
    (->> points
         (remove #(and (not include-expired?) (expired-at? (get-in % [:payload :expires]) now)))
         (keep #(get-in % [:payload :id]))
         distinct
         vec)))

(when-let [p (some-> (ns-resolve 'hive-spi.memory.ports 'IMemoryStoreScan) deref)]
  (extend QdrantMemoryStore
    p
    {:scan-ids (fn [{:keys [config client-atom fallback-atom]} {:keys [include-expired?]}]
                 (if-let [c @client-atom]
                   (scan-ids! (deadline/read-client c config)
                              (:collection-name config default-collection)
                              include-expired?)
                   (let [now (java.time.Instant/now)]
                     (->> (vals (:entries @fallback-atom))
                          (remove #(and (not include-expired?) (expired-at? (:expires %) now)))
                          (mapv :id)))))}))

;; =============================================================================
;; IMemoryStoreCount / IMemoryStorePage: exact count, one page per call
;; =============================================================================
;;
;; Resolved by name: hive-spi builds without the ports load this namespace
;; unchanged. A caller that wanted a number used to read every row (carto's
;; catchup count timed out at 15 s on a store of millions of points); here
;; qdrant counts server-side and a walk holds one page per round trip.
;;
;; The live filter is query-entries' filter plus :exclude-tags as a
;; must-not clause, so a count and a walk of the same opts agree. Expiry is
;; not filterable server-side, so the live branch, like query-entries,
;; ignores :include-expired?. A failure throws: never 0, never an empty page.

(defn- live-filter
  "Mechanism: pure. The Common$Filter for opts, or nil for match-all."
  [{:keys [exclude-tags] :as opts}]
  (let [f (cond-> (build-must-keyword opts)
            (seq exclude-tags) (assoc :must-not-keyword {:tags (mapv str exclude-tags)}))]
    (when (seq f) (q-api/->filter f))))

(defn- guarded-read
  "Run (thunk) under the circuit breaker; an open circuit or a failure
   throws ex-info carrying OP."
  [op thunk]
  (when-let [gate (circuit/check)]
    (throw (ex-info (str "qdrant " (name op) ": circuit open") {:op op :gate gate})))
  (try
    (let [r (thunk)]
      (circuit/record-success!)
      r)
    (catch Throwable t
      (circuit/record-failure!)
      (throw (ex-info (str "qdrant " (name op) " failed: " (ex-message t))
                      {:op op :failure (failure/->legacy-map (failure/classify t))}
                      t)))))

(defn- fallback-match?
  "Mechanism: pure. Does in-memory ENTRY satisfy query-entries' filter
   keys, evaluated as the live filter would plus expiry."
  [{:keys [type tags project-id project-ids exclude-tags include-expired?]} now entry]
  (let [etags (set (map str (:tags entry)))
        pids  (->project-id-list project-id project-ids)]
    (and (or (nil? type) (= (first (->type-token type)) (first (->type-token (:type entry)))))
         (every? #(contains? etags (str %)) tags)
         (not-any? #(contains? etags (str %)) exclude-tags)
         (or (nil? pids) (some #{(str (:project-id entry))} pids))
         (or include-expired? (not (expired-at? (:expires entry) now))))))

(defn- fallback-matches
  "Every in-memory entry matching OPTS, in id order."
  [fallback-atom opts]
  (let [now (java.time.Instant/now)]
    (->> (vals (:entries @fallback-atom))
         (filter #(fallback-match? opts now %))
         (sort-by (comp str :id)))))

(defn- project-row
  "ROW cut to \"id\" plus the payload keys of `build-payload-keys`."
  [opts row]
  (select-keys row (map keyword (build-payload-keys opts))))

(defn- count-live!
  "Boundary: IO. Qdrant's exact count of the points matching OPTS."
  [client collection-name opts]
  (long (.get (.countAsync (:client client) ^String collection-name (live-filter opts) true))))

(defn- page-live!
  "Boundary: IO. One scroll page from CURSOR (nil starts the walk); the
   cursor is qdrant's own next-page PointId, opaque to the caller."
  [client collection-name {:keys [limit cursor] :or {limit 100} :as opts}]
  (let [b (-> (Points$ScrollPoints/newBuilder)
              (.setCollectionName ^String collection-name)
              (.setLimit (int limit))
              (.setWithPayload (WithPayloadSelectorFactory/include ^List (build-payload-keys opts))))
        _ (when-let [f (live-filter opts)] (.setFilter b f))
        _ (when cursor (.setOffset b cursor))
        resp (.get (.scrollAsync (:client client) (.build b)))]
    {:rows        (mapv (comp point->entry q-api/point->map) (.getResultList resp))
     :next-cursor (when (.hasNextPageOffset resp) (.getNextPageOffset resp))}))

(defn- count-entries*
  [{:keys [config client-atom fallback-atom]} opts]
  (if-let [c @client-atom]
    (guarded-read :count-entries
                  #(count-live! (deadline/read-client c config)
                                (:collection-name config default-collection) opts))
    (long (count (fallback-matches fallback-atom opts)))))

(defn- query-page*
  [{:keys [config client-atom fallback-atom]} {:keys [limit cursor] :or {limit 100} :as opts}]
  (if-let [c @client-atom]
    (guarded-read :query-page
                  #(page-live! (deadline/read-client c config)
                               (:collection-name config default-collection) opts))
    (let [after (cond->> (fallback-matches fallback-atom opts)
                  cursor (drop-while #(neg? (compare (str (:id %)) cursor)))
                  cursor (drop-while #(= (str (:id %)) cursor)))
          page  (take limit after)]
      {:rows        (mapv #(project-row opts %) page)
       :next-cursor (when (seq (drop limit after)) (str (:id (last page))))})))

(when-let [p (some-> (ns-resolve 'hive-spi.memory.ports 'IMemoryStoreCount) deref)]
  (extend QdrantMemoryStore p {:count-entries count-entries*}))

(when-let [p (some-> (ns-resolve 'hive-spi.memory.ports 'IMemoryStorePage) deref)]
  (extend QdrantMemoryStore p {:query-page query-page*}))

;; =============================================================================
;; :distinct-values: every value of one payload field, with its count
;; =============================================================================

(def ^:const default-distinct-limit
  "Most distinct values `distinct-values` answers before it refuses."
  100000)

(defprotocol IDistinctValues
  (distinct-values [this field opts]
    "Every distinct value of payload FIELD (string or keyword) among the
     points matching OPTS (query-entries' filter keys), each once, as
     [{:value v :count n}] by count descending. Exact: when there are more
     than (:limit opts 100000) values it throws
     :qdrant/distinct-values-truncated instead of answering a prefix. A
     failed read throws; it never answers []."))

(defn- facet-value
  "The Clojure value of a FacetValue: a string, a long or a boolean."
  [^Points$FacetValue v]
  (cond
    (.hasStringValue v)  (.getStringValue v)
    (.hasIntegerValue v) (.getIntegerValue v)
    (.hasBoolValue v)    (.getBoolValue v)))

(defn- facet-live!
  "Boundary: IO. One exact facet RPC over FIELD asking for LIMIT values."
  [client collection-name field limit opts]
  (let [b (-> (Points$FacetCounts/newBuilder)
              (.setCollectionName ^String collection-name)
              (.setKey ^String field)
              (.setLimit (long limit))
              (.setExact true))
        _ (when-let [f (live-filter opts)] (.setFilter b f))]
    (mapv (fn [^Points$FacetHit h] {:value (facet-value (.getValue h)) :count (.getCount h)})
          (.get (.facetAsync (:client client) (.build b))))))

(defn- fallback-distinct
  "Mechanism: pure. The distinct values of FIELD over in-memory ENTRIES, a
   list value counting each of its elements, by count descending."
  [entries field]
  (let [k (keyword field)]
    (->> entries
         (mapcat #(let [v (get % k)] (if (sequential? v) (distinct v) (some-> v vector))))
         frequencies
         (map (fn [[v n]] {:value v :count (long n)}))
         (sort-by (juxt (comp - :count) (comp str :value)))
         vec)))

(defn- distinct-values*
  [{:keys [config client-atom fallback-atom]} field {:keys [limit] :or {limit default-distinct-limit} :as opts}]
  (let [field (name field)
        hits  (if-let [c @client-atom]
                (guarded-read :distinct-values
                              #(facet-live! (deadline/read-client c config)
                                            (:collection-name config default-collection)
                                            field (inc limit) opts))
                (fallback-distinct (fallback-matches fallback-atom opts) field))]
    (when (> (count hits) limit)
      (throw (ex-info (str "qdrant distinct-values: " field " has more than " limit " values")
                      {:error :qdrant/distinct-values-truncated :field field :limit limit})))
    hits))

(extend QdrantMemoryStore IDistinctValues {:distinct-values distinct-values*})

(defn create-store
  "Construct a QdrantMemoryStore. Does NOT open a connection —
   call (proto/connect! store cfg) to activate."
  ([] (create-store {}))
  ([config]
   (->QdrantMemoryStore (merge {:collection-name default-collection
                                :vector-size     default-vector-size
                                :distance        :cosine}
                               config)
                        (atom nil)          ;; client-atom
                        (atom (empty-fallback)) ;; fallback-atom
                        (atom false))))     ;; connected?-atom

(defn rebuild-payload-index!
  "Supervised rebuild of one payload index of STORE's collection on disk:
   delete the index on FIELD and create it with on_disk true (see
   `connect/rebuild-payload-index!`). A dry run unless OPTS carries
   :i-mean-it true; answers {:dry-run? :collection :field :before :after
   :plan}. Never called at boot: the ensure path only reports an index whose
   schema differs.

   STORE may be decorated (the registry holds the decorated store); it is
   peeled to the QdrantMemoryStore underneath. Throws when it is not
   connected.

     (rebuild-payload-index! (hive-spi.memory.registry/get-store :carto) \"tags\")
     (rebuild-payload-index! (hive-spi.memory.registry/get-store :carto) \"tags\"
                             {:i-mean-it true})"
  ([store field] (rebuild-payload-index! store field {}))
  ([store field opts]
   (let [base (loop [s store]
                (if (and (not (instance? QdrantMemoryStore s))
                         (some-> (resolve 'hive-spi.memory.decorate/decorator?) deref (#(% s))))
                  (recur (@(resolve 'hive-spi.memory.decorate/inner-store) s))
                  s))
         {:keys [config client-atom]} base
         c    (when (instance? QdrantMemoryStore base) @client-atom)]
     (when-not c
       (throw (ex-info "rebuild-payload-index!: the store is not a connected qdrant store"
                       {:error :qdrant/not-connected :store (type base)})))
     (connect/rebuild-payload-index!
      c (merge config opts {:collection-name (:collection-name config default-collection)
                            :field           (name field)})))))