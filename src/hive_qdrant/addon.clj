(ns hive-qdrant.addon
  "IAddon implementation for Qdrant vector database backend.

   Registers QdrantMemoryStore in the multi-store registry of
   hive-mcp.protocols.memory. The slot is parameterizable so that more
   than one QdrantAddon instance can coexist (carto + kanban + …) — each
   backed by its own collection. The addon-id is also parameterizable so
   the addon-registry sees them as distinct.

   Slot resolution (highest wins):
     1. `:registry-key` in the initialize! config
     2. `:registry-key` in the create-addon config (creation-time default)
     3. `:carto`                             (backward-compat default)

   addon-id resolution (highest wins):
     1. `:addon/id` injected into config by manifest/prepare-config
     2. `:addon/id` (or `:addon-id`) in the create-addon config
     3. \"hive.qdrant\"                       (backward-compat default)

   Connection config is resolved via hive-di defconfig
   (see `hive-qdrant.config/QdrantConfig`). Env vars QDRANT_HOST,
   QDRANT_PORT, QDRANT_API_KEY, QDRANT_TLS drive the connection;
   explicit values from the addon manifest / init-from-manifest! win as
   overrides.

   Usage (from hive-mcp addon discovery or manual):
     (require '[hive-qdrant.addon :as qdrant-addon])
     (require '[hive-mcp.addons.core :as addons])

     ;; Manifest-driven (the normal path): two manifests under
     ;; META-INF/hive-addons/ — one with :registry-key :carto, one with
     ;; :registry-key :kanban — register two distinct addon-ids.

     ;; Manual:
     (addons/register-addon! (qdrant-addon/create-addon))
     (addons/init-addon! \"hive.qdrant\"
       {:collection-name \"carto_snippets\"})"
  (:require [hive-dsl.result :as r]
            [hive-spi.embeddings.ports :as embed-proto]
            [hive-spi.memory.ports :as mem-proto]
            [hive-spi.memory.registry :as mem-reg]
            [hive-qdrant.config :as cfg]
            [hive-qdrant.store :as store]
            [taoensso.timbre :as log]
            [hive-addon.protocol :as addon-proto]
            [hive-addon.host :as host]
            [hive-qdrant.queue :as queue]
            [hive-qdrant.circuit :as circuit]
            [hive-qdrant.outbox :as outbox]))

;; =============================================================================
;; Host services
;; =============================================================================

(host/defsoft resolve-provider-for-type
  'hive-mcp.embeddings.service/resolve-provider-for-type
  :absent (constantly nil)
  :doc "Resolve the embedding provider registered for an embed-type.

   Soft-resolved: the host owns the :embedder registry, and this addon is
   published to maven while the host is not. Absent host, or host loaded after
   this addon, returns nil and the embedder degrades to zero-vector writes.")

(def ^:const default-registry-key
  "Default multi-store registry slot when manifest doesn't override."
  :carto)

(def ^:const default-addon-id
  "Default addon-id when manifest doesn't supply one."
  "hive.qdrant")

(defn- resolve-slot
  "Slot precedence: initialize-config :registry-key > creation-time
   slot-atom > :carto default."
  [config slot-atom]
  (or (:registry-key config) @slot-atom default-registry-key))

(defn- resolve-addon-id
  "addon-id precedence: config :addon/id (manifest-injected) > config
   :addon-id (manual) > slot-atom-default."
  [config default-id]
  (or (:addon/id config) (:addon-id config) default-id))

(host/defsoft space-for-resolved
  'hive-mcp.embeddings.service/space-for-resolved
  :absent (constantly nil)
  :doc "The EmbeddingSpace of a resolved provider (provider, model, exact
   digest, dimension, revisions), or nil. Soft-resolved like
   `resolve-provider-for-type`: absent host means no nameable space, and the
   collection is neither stamped nor checked.")

(defn- embedding-space
  "The EmbeddingSpace the slot's vectors live in, for a slot whose manifest
   opts into `:embed-type`; nil for a zero-vector slot (no embed-type), an
   absent host, or a provider whose space cannot be named. Never throws: a
   failed lookup only leaves the collection unguarded, and says so."
  [embed-type]
  (when embed-type
    (try
      (some-> (resolve-provider-for-type (keyword embed-type)) space-for-resolved)
      (catch Throwable t
        (log/warn "hive-qdrant: embedding space of" embed-type
                  "could not be named; collection provenance unguarded:" (ex-message t))
        nil))))

(host/defsoft host-config-value
  'hive-mcp.config.core/get-config-value
  :absent (constantly nil)
  :doc "Read a dotted key from the host config (hive-mcp's config.edn).
   Soft-resolved: absent host answers nil, and the defaults apply.")

(def payload-index-on-disk-defaults
  "Whether a slot's keyword payload indexes are created on disk, when
   neither the addon config nor the host config says. On for :carto (the
   carto-snippets collection, millions of points: its in-RAM keyword indexes
   were gigabytes of qdrant's resident set); every other slot keeps the
   in-RAM indexes it always had."
  {:carto true})

(defn- ->bool
  "V as a boolean when it reads as one (true/false or their strings), else nil."
  [v]
  (cond
    (boolean? v) v
    (string? v)  (case (.toLowerCase ^String (.trim ^String v)) "true" true "false" false nil)
    :else        nil))

(defn- payload-index-on-disk?
  "Whether SLOT creates its keyword payload indexes on disk. Precedence:

     1. :payload-index-on-disk? in the addon CONFIG (manifest / init config)
     2. services.<slot>-store.payload-index-on-disk? in the host config, read
        through LOOKUP (dotted key -> value), the naming of the other
        services.carto-store.* keys
     3. `payload-index-on-disk-defaults` (true for :carto, false otherwise)

   Only creates of missing indexes and `store/rebuild-payload-index!` act on
   it: an existing index is never rebuilt at boot."
  ([config slot] (payload-index-on-disk? config slot host-config-value))
  ([config slot lookup]
   (let [host-key (str "services." (name slot) "-store.payload-index-on-disk?")
         v        (->> [(:payload-index-on-disk? config)
                        (try (lookup host-key) (catch Throwable _ nil))]
                       (map ->bool)
                       (remove nil?)
                       first)]
     (if (some? v)
       v
       (boolean (get payload-index-on-disk-defaults slot false))))))

(defn- make-embedder
  "Build the injected snippet embedder for a slot, or nil.

   Only slots whose manifest opts in via `:embed-type` (the :carto slot) get a
   vectorizer; the :kanban slot omits it and keeps zero-vector writes. The model
   is NOT hardcoded — it is resolved per call from the `:embedder` registry in
   `~/.config/hive-mcp/config.edn` via `resolve-provider-for-type`, so swapping
   the model is a config-only change (DI). Per-call resolution also makes this
   robust to addon/embedding-service boot order and live config edits. The
   `:carto-snippet` type falls back to the memory lane's default provider
   (qwen3-embedding:4b, 2560d) — the shared space with memory.

   A failed embed THROWS: `store/resolve-vector` turns it into the refusal the
   caller reads, and that refusal then names the cause (a full queue, a
   provider that is down) instead of \"embedder returned no vector\". nil means
   only that no provider is routed for the type."
  [embed-type]
  (when embed-type
    (let [etype (keyword embed-type)]
      (fn [text]
        (when-let [provider (:provider (resolve-provider-for-type etype))]
          (embed-proto/embed-text provider text))))))

(defn- drain-queue!
  "Replay the shared write queue against every connected slot, off the
   caller's thread. Fired when the circuit closes and after a slot attaches
   an outbox that recovered writes from a previous process."
  []
  (future
    (try
      (queue/drain! {:dispatch-fn   queue/routed-dispatch
                     :circuit-open? circuit/open?})
      (catch Throwable t
        (log/warn "hive-qdrant queue drain failed:" (ex-message t))))))

(defonce ^:private drain-listener
  (fn [] (drain-queue!)))

(defn- outbox-path
  "The outbox file for CONFIG, or nil when the queue stays in RAM.
   :outbox-path names the file; :outbox? true takes the default path."
  [config]
  (or (not-empty (str (:outbox-path config)))
      (when (:outbox? config) (outbox/default-path))))

(defn- wire-replay!
  "Route STORE's queued writes to it, mirror the queue to the configured
   outbox, and drain on recovery. Returns the outbox summary, or nil."
  [store collection config]
  (queue/register-dispatcher! collection (queue/make-store-dispatch store))
  (circuit/subscribe! drain-listener)
  (let [summary (when-let [path (outbox-path config)]
                  (queue/attach-outbox! (outbox/file-outbox path) path))]
    (when (pos? (queue/size))
      (drain-queue!))
    summary))

(defn- unwire-replay!
  "Undo `wire-replay!` for COLLECTION. The drain listener goes once no slot
   is left to replay into."
  [collection]
  (when collection
    (queue/unregister-dispatcher! collection))
  (when-not (queue/any-dispatcher?)
    (circuit/unsubscribe! drain-listener))
  nil)

(defrecord QdrantAddon [store-atom slot-atom addon-id-atom]
  addon-proto/IAddon

  (addon-id [_this] @addon-id-atom)

  (addon-type [_this] :native)

  (capabilities [_this]
    #{:vector-search :health-reporting :cartography})

  (initialize! [_this config]
    (try
      (let [;; Hive-di handles env resolution, blank->nil, and type coercion.
            ;; Manifest-supplied config is passed as overrides — explicit
            ;; values win over env, blank strings fall through to env/default.
            cfg-result (cfg/resolve-QdrantConfig (or config {}))
            slot       (resolve-slot config slot-atom)]
        (if (r/err? cfg-result)
          {:success? false
           :errors   [(str "QdrantConfig resolution failed: "
                           (pr-str (:errors cfg-result)))]
           :metadata {:backend "qdrant"}}
          (let [resolved (merge (:ok cfg-result)
                                ;; Carry through store-only knobs that the
                                ;; operator may override without being part
                                ;; of the typed QdrantConfig surface.
                                (select-keys config [:vector-size :distance]))
                space    (embedding-space (:embed-type config))
                resolved (cond-> (assoc resolved :payload-index-on-disk?
                                        (payload-index-on-disk? config slot))
                           space (assoc :embedding-space space))
                embedder (make-embedder (:embed-type config))
                store    (store/create-store
                          (cond-> (select-keys resolved [:host :port :collection-name :api-key :tls? :vector-size :distance :read-deadline-ms :search-deadline-ms :write-deadline-ms :payload-index-on-disk?])
                            embedder (assoc :embedder embedder)
                            (:keep-vector-on-embed-failure? config)
                            (assoc :keep-vector-on-embed-failure? true)))
                result   (mem-proto/connect! store resolved)]
            (if (:success? result)
              (let [outbox (wire-replay! store (:collection-name resolved) config)]
                (reset! store-atom store)
                (reset! slot-atom slot)
                (mem-reg/register-store! slot store)
                (log/info "QdrantAddon initialized — registered under"
                          slot
                          {:host       (:host resolved)
                           :port       (:port resolved)
                           :tls?       (:tls? resolved)
                           :collection (:collection-name resolved)
                           :addon-id   @addon-id-atom
                           :outbox     outbox})
                {:success? true :errors [] :metadata (cond-> {:backend "qdrant"
                                                              :slot    slot}
                                                       outbox (assoc :outbox outbox))})
              {:success? false
               :errors   (:errors result)
               :metadata {:backend "qdrant"}}))))
      (catch Exception e
        {:success? false
         :errors   [(.getMessage e)]
         :metadata {:backend "qdrant"}})))

  (shutdown! [_this]
    (when-let [store @store-atom]
      (try (mem-proto/disconnect! store) (catch Throwable _ nil))
      (unwire-replay! (get-in store [:config :collection-name]))
      (mem-reg/unregister-store! @slot-atom)
      (reset! store-atom nil)
      (log/info "QdrantAddon shut down" {:slot @slot-atom :addon-id @addon-id-atom}))
    nil)

  (tools [_this] [])

  (schema-extensions [_this] {})

  (health [_this]
    (if-let [store @store-atom]
      (let [h (mem-proto/health-check store)]
        {:status  (if (:healthy? h) :ok :down)
         :details h})
      {:status :down
       :details {:reason "not initialized"}}))

  (excluded-tools [_this] #{}))

(defn create-addon
  "Create a QdrantAddon instance. Actual configuration applied at
   initialize!. Accepts an optional config map for manifest compatibility.

   Two manifest-supplied keys influence creation-time defaults:
   - `:registry-key`   — registry slot to occupy (default :carto). Lets a
     second manifest register under :kanban.
   - `:addon/id`       — addon-id, defaults to \"hive.qdrant\". Required to
     differ when registering more than one QdrantAddon instance."
  ([]
   (create-addon {}))
  ([config]
   (->QdrantAddon (atom nil)
                  (atom (or (:registry-key config) default-registry-key))
                  (atom (resolve-addon-id config default-addon-id)))))
