(ns hive-qdrant.fake-qdrant
  "An in-memory stand-in for the qdrant java client, so a test can drive the
   store's LIVE branch (the one that upserts points) without a cluster.

   clj-qdrant.api calls its client reflectively (.upsertAsync, .retrieveAsync,
   .searchAsync, .deleteAsync; clj-qdrant.schema .createCollectionAsync and
   .deleteCollectionAsync; hive-qdrant.store .collectionExistsAsync), so any
   object answering those methods is a client.
   This one keeps the PointStructs the store upserts: a test reads back what
   would have gone over the wire (payload keys, vector) through `payload` and
   `point-vector`, instead of redefining the api functions. It also keeps the
   names of the collections created on it, and counts the create calls
   (`create-calls`), so a test can see whether connect sent a create.

   Retrieved points carry their vector where a real qdrant puts it: on the
   VectorOutput `dense` field, with the deprecated `data` field empty (probed
   against qdrant 1.17.1). `(client {:vector-field :data})` answers the way a
   pre-dense server did, to exercise a reader's fallback.

   Search ranks every stored point by cosine similarity and ignores the
   request's filter: enough for single-scope tests, not a filter oracle.

     (def c (client))
     (reset! (:client-atom store) {:client c})
     (reset! (:connected?-atom store) true)"
  (:import [io.qdrant.client.grpc Collections$CollectionConfig Collections$CollectionInfo
            Collections$CreateCollection Collections$PayloadIndexParams
            Collections$PayloadSchemaInfo Collections$PayloadSchemaType JsonWithInt$Value
            Common$Condition Common$FieldCondition Points$BatchResult Points$QueryPoints
            Points$DenseVector Points$FacetCounts Points$FacetHit Points$FacetValue
            Points$PointStruct
            Points$RetrievedPoint Points$ScoredPoint Points$ScrollPoints
            Points$ScrollResponse Points$SearchPoints
            Points$VectorOutput Points$VectorsOutput]
           [java.util List]
           [java.util.concurrent CompletableFuture]))

(definterface IFakeQdrant
  (upsertAsync [collection points])
  (retrieveAsync [collection ids withPayload withVectors consistency])
  (searchAsync [request])
  (scrollAsync [request])
  (countAsync [collection filter exact])
  (facetAsync [request])
  (queryBatchAsync [collection requests])
  (deleteAsync [collection ids-or-filter])
  (collectionExistsAsync [collection])
  (getCollectionInfoAsync [collection])
  (createCollectionAsync [request])
  (deleteCollectionAsync [collection])
  (createPayloadIndexAsync [collection field schema-type params wait ordering timeout])
  (deletePayloadIndexAsync [collection field wait ordering timeout]))

(defn- done [v] (CompletableFuture/completedFuture v))

(defn- schema-info
  "The PayloadSchemaInfo the fake answers for an index of TYPE created with
   PARAMS (nil: none), over N points."
  [type params n]
  (let [b (-> (Collections$PayloadSchemaInfo/newBuilder)
              (.setDataType ^Collections$PayloadSchemaType type)
              (.setPoints (long n)))]
    (when params (.setParams b ^Collections$PayloadIndexParams params))
    (.build b)))

(defn- on-disk-of
  "The on_disk flag PARAMS carries for a keyword index, or nil when unset."
  [params]
  (when (and params (.hasKeywordIndexParams ^Collections$PayloadIndexParams params))
    (let [kw (.getKeywordIndexParams ^Collections$PayloadIndexParams params)]
      (when (.hasOnDisk kw) (.getOnDisk kw)))))

(defn- point-key
  "The stored-point key for a qdrant PointId: its uuid string."
  [point-id]
  (.getUuid ^io.qdrant.client.grpc.Common$PointId point-id))

(defn- stored-vector
  "The vector a PointStruct carries. clj-qdrant writes the dense field; the
   deprecated data field is read as a fallback."
  [^Points$PointStruct ps]
  (let [v (.. ps getVectors getVector)]
    (vec (if (.hasDense v) (.. v getDense getDataList) (.getDataList v)))))

(defn vector-output
  "A VectorOutput carrying the floats XS on FIELD: :dense, where qdrant
   1.17 answers a retrieve, or :data, the deprecated field older servers
   filled."
  [field xs]
  (let [floats ^Iterable (map float xs)
        b      (Points$VectorOutput/newBuilder)]
    (.build (case field
              :dense (.setDense b (-> (Points$DenseVector/newBuilder)
                                      (.addAllData floats)
                                      .build))
              :data  (.addAllData b floats)))))

(defn retrieved-point
  "A RetrievedPoint whose vectors output is VECTOR-OUTPUT (nil: no vectors)."
  [^Points$PointStruct ps vector-output]
  (let [b (-> (Points$RetrievedPoint/newBuilder)
              (.setId (.getId ps))
              (.putAllPayload (.getPayloadMap ps)))]
    (when vector-output
      (.setVectors b ^Points$VectorsOutput
                   (-> (Points$VectorsOutput/newBuilder)
                       (.setVector ^Points$VectorOutput vector-output)
                       .build)))
    (.build b)))

(defn- retrieved [vector-field ^Points$PointStruct ps]
  (retrieved-point ps (vector-output vector-field (stored-vector ps))))

(defn- cosine [a b]
  (let [dot (reduce + (map * a b))
        na  (Math/sqrt (reduce + (map * a a)))
        nb  (Math/sqrt (reduce + (map * b b)))]
    (if (or (zero? na) (zero? nb)) 0.0 (/ dot (* na nb)))))

(defn- scored [^Points$PointStruct ps score]
  (-> (Points$ScoredPoint/newBuilder)
      (.setId (.getId ps))
      (.putAllPayload (.getPayloadMap ps))
      (.setScore (float score))
      .build))

(deftype FakeQdrant [store vector-field collections creates metadata indexes index-calls]
  IFakeQdrant
  (upsertAsync [_ _collection points]
    (swap! store into (map (fn [^Points$PointStruct ps] [(point-key (.getId ps)) ps])) points)
    (done nil))
  (retrieveAsync [_ _collection ids _with-payload _with-vectors _consistency]
    (done (into [] (keep #(some->> (get @store (point-key %)) (retrieved vector-field))) ids)))
  (searchAsync [_ request]
    (let [^Points$SearchPoints req request
          q (vec (.getVectorList req))]
      (done (->> (vals @store)
                 (map (fn [ps] [ps (cosine q (stored-vector ps))]))
                 (sort-by second >)
                 (take (.getLimit req))
                 (mapv (fn [[ps s]] (scored ps s)))))))
  (scrollAsync [_ request]
    ;; Pages the stored points in key order from the request's offset,
    ;; honouring the payload include selector. Like search, it ignores the
    ;; request's filter: a paging oracle, not a filter oracle.
    (let [^Points$ScrollPoints req request
          sorted (sort-by key @store)
          offset (when (.hasOffset req) (point-key (.getOffset req)))
          after  (if offset (drop-while #(not= offset (key %)) sorted) sorted)
          after  (if offset (rest after) after)
          page   (take (.getLimit req) after)
          more   (seq (drop (.getLimit req) after))
          sel    (.getWithPayload req)
          fields (when (and (.hasInclude sel) (seq (.. sel getInclude getFieldsList)))
                   (set (.. sel getInclude getFieldsList)))
          b      (Points$ScrollResponse/newBuilder)]
      (doseq [[_ ^Points$PointStruct ps] page]
        (let [pb (-> (Points$RetrievedPoint/newBuilder) (.setId (.getId ps)))]
          (doseq [[k v] (.getPayloadMap ps)
                  :when (or (nil? fields) (contains? fields k))]
            (.putPayload pb k v))
          (.addResult b (.build pb))))
      (when more
        (.setNextPageOffset b (.getId ^Points$PointStruct (val (last page)))))
      (done (.build b))))
  (countAsync [_ _collection _filter _exact]
    (done (long (count @store))))
  (facetAsync [_ request]
    ;; Counts the string values of the request's key, a list counting each
    ;; element, and cuts at the limit WITHOUT saying so, as qdrant does.
    ;; Ignores the filter, like search and scroll.
    (let [^Points$FacetCounts req request
          k    (.getKey req)
          seen (mapcat (fn [^Points$PointStruct ps]
                         (let [v (get (.getPayloadMap ps) k)]
                           (cond
                             (nil? v) []
                             (.hasListValue ^JsonWithInt$Value v)
                             (distinct (map #(.getStringValue ^JsonWithInt$Value %)
                                            (.. ^JsonWithInt$Value v getListValue getValuesList)))
                             :else [(.getStringValue ^JsonWithInt$Value v)])))
                       (vals @store))]
      (done (->> (frequencies seen)
                 (sort-by (juxt (comp - val) key))
                 (take (.getLimit req))
                 (mapv (fn [[s n]]
                         (-> (Points$FacetHit/newBuilder)
                             (.setValue (-> (Points$FacetValue/newBuilder) (.setStringValue s) .build))
                             (.setCount (long n))
                             .build)))))))
  (queryBatchAsync [_ _collection requests]
    ;; One BatchResult per request, in order: the stored points whose payload
    ;; satisfies every keyword condition of the request's filter, up to its
    ;; limit, with their vectors when asked. Honours the filter, unlike
    ;; search and scroll: which point answers is the whole question here.
    (done (mapv (fn [^Points$QueryPoints req]
                  (let [conds (mapv #(.getField ^Common$Condition %) (.. req getFilter getMustList))
                        hit?  (fn [^Points$PointStruct ps]
                                (every? (fn [^Common$FieldCondition c]
                                          (let [v (get (.getPayloadMap ps) (.getKey c))]
                                            (and v (= (.. c getMatch getKeyword)
                                                      (.getStringValue ^JsonWithInt$Value v)))))
                                        conds))
                        rows  (take (.getLimit req) (filter hit? (vals @store)))]
                    (-> (Points$BatchResult/newBuilder)
                        (.addAllResult
                         ^Iterable
                         (mapv (fn [^Points$PointStruct ps]
                                 (let [b (-> (Points$ScoredPoint/newBuilder)
                                             (.setId (.getId ps))
                                             (.putAllPayload (.getPayloadMap ps)))]
                                   (when (.. req getWithVectors getEnable)
                                     (.setVectors b (.getVectors ^Points$RetrievedPoint
                                                                 (retrieved vector-field ps))))
                                   (.build b)))
                               rows))
                        .build)))
                requests)))
  (deleteAsync [_ _collection ids-or-filter]
    (when (instance? List ids-or-filter)
      (swap! store #(apply dissoc % (map point-key ids-or-filter))))
    (done nil))
  (collectionExistsAsync [_ collection]
    (done (contains? @collections collection)))
  (getCollectionInfoAsync [_ collection]
    (if (contains? @collections collection)
      (done (-> (Collections$CollectionInfo/newBuilder)
                (.setConfig (-> (Collections$CollectionConfig/newBuilder)
                                (.putAllMetadata (get @metadata collection {}))
                                .build))
                (.putAllPayloadSchema
                 (into {} (map (fn [[field {:keys [type params]}]]
                                 [field (schema-info type params (count @store))]))
                       (get @indexes collection {})))
                .build))
      (throw (RuntimeException. (str "NOT_FOUND: collection " collection)))))
  (createCollectionAsync [_ request]
    (swap! creates inc)
    (let [^Collections$CreateCollection req request
          n (.getCollectionName req)]
      (if (contains? @collections n)
        (throw (RuntimeException. (str "ALREADY_EXISTS: collection " n)))
        (do (swap! collections conj n)
            (swap! metadata assoc n (into {} (.getMetadataMap req))))))
    (done nil))
  (deleteCollectionAsync [_ collection]
    (swap! collections disj collection)
    (swap! indexes dissoc collection)
    (reset! store {})
    (done nil))
  (createPayloadIndexAsync [_ collection field schema-type params wait _ordering _timeout]
    ;; Like qdrant: a create on an indexed field replaces its index.
    (when-not (contains? @collections collection)
      (throw (RuntimeException. (str "NOT_FOUND: collection " collection))))
    (swap! index-calls conj {:op :create :collection collection :field field
                             :type schema-type :params params
                             :on-disk (on-disk-of params) :wait wait})
    (swap! indexes assoc-in [collection field] {:type schema-type :params params})
    (done nil))
  (deletePayloadIndexAsync [_ collection field wait _ordering _timeout]
    (when-not (contains? @collections collection)
      (throw (RuntimeException. (str "NOT_FOUND: collection " collection))))
    (swap! index-calls conj {:op :delete :collection collection :field field :wait wait})
    (swap! indexes update collection dissoc field)
    (done nil)))

(defn client
  "A fresh, empty fake qdrant client. Retrieved vectors ride the `dense`
   field, as a real server answers; {:vector-field :data} puts them on the
   deprecated `data` field instead. It remembers the collections created on
   it (`collectionExistsAsync` answers from them) and counts every create
   call, see `create-calls`."
  ([] (client {}))
  ([{:keys [vector-field] :or {vector-field :dense}}]
   (->FakeQdrant (atom {}) vector-field (atom #{}) (atom 0) (atom {}) (atom {}) (atom []))))

(defn seed-index!
  "Make collection COLL on the fake C hold a payload index on FIELD of
   SCHEMA-TYPE (a PayloadSchemaType) with PARAMS (nil: none, which is how an
   in-RAM keyword index was created), as if a previous process had made it.
   Records no index call."
  [^FakeQdrant c coll field schema-type params]
  (swap! (.-indexes c) assoc-in [coll field] {:type schema-type :params params})
  c)

(defn index-calls
  "Every payload index create and delete that reached the fake C, in order:
   {:op :create|:delete :collection :field ...}; a create also carries
   :type, :params and :on-disk (the keyword params' on_disk, nil if unset)."
  [^FakeQdrant c]
  @(.-index-calls c))

(defn reset-index-calls!
  "Forget the index calls recorded on the fake C."
  [^FakeQdrant c]
  (reset! (.-index-calls c) [])
  c)

(defn metadata
  "The qdrant metadata map (string -> JsonWithInt$Value) collection COLL was
   created with on the fake C, or nil when C holds no such collection."
  [^FakeQdrant c coll]
  (when (contains? @(.-collections c) coll)
    (get @(.-metadata c) coll {})))

(defn seed-collection!
  "Make collection COLL exist on the fake C with qdrant metadata MD (string
   -> JsonWithInt$Value; {} for a legacy, unstamped collection), as if a
   previous process had created it. Counts no create call."
  [^FakeQdrant c coll md]
  (swap! (.-collections c) conj coll)
  (swap! (.-metadata c) assoc coll md)
  c)

(defn create-calls
  "How many times createCollectionAsync reached the fake C, whether or not
   the collection already existed."
  [^FakeQdrant c]
  @(.-creates c))

(defn collections
  "The names of the collections created on the fake C and not deleted."
  [^FakeQdrant c]
  @(.-collections c))

(defn broken-client
  "A client whose every call throws an exception with MESSAGE, the way the
   java client fails. hive-qdrant.failure/classify reads the message: one
   naming UNAVAILABLE is transient, anything else fatal."
  [message]
  (let [boom #(throw (RuntimeException. ^String message))]
    (reify IFakeQdrant
      (upsertAsync [_ _ _] (boom))
      (retrieveAsync [_ _ _ _ _ _] (boom))
      (searchAsync [_ _] (boom))
      (scrollAsync [_ _] (boom))
      (countAsync [_ _ _ _] (boom))
      (facetAsync [_ _] (boom))
      (queryBatchAsync [_ _ _] (boom))
      (deleteAsync [_ _ _] (boom))
      (collectionExistsAsync [_ _] (boom))
      (createCollectionAsync [_ _] (boom))
      (deleteCollectionAsync [_ _] (boom)))))

(defn flaky-upserts
  "A client over the fake C whose upserts throw an exception with MESSAGE
   while the atom FAILING? holds true; every other call, reads included,
   reaches C. Read stored points back through C itself."
  [^FakeQdrant c failing? message]
  (reify IFakeQdrant
    (upsertAsync [_ collection pts]
      (if @failing?
        (throw (RuntimeException. ^String message))
        (.upsertAsync c collection pts)))
    (retrieveAsync [_ collection ids with-payload with-vectors consistency]
      (.retrieveAsync c collection ids with-payload with-vectors consistency))
    (searchAsync [_ request] (.searchAsync c request))
    (scrollAsync [_ request] (.scrollAsync c request))
    (countAsync [_ collection filter exact] (.countAsync c collection filter exact))
    (facetAsync [_ request] (.facetAsync c request))
    (deleteAsync [_ collection ids-or-filter] (.deleteAsync c collection ids-or-filter))
    (collectionExistsAsync [_ collection] (.collectionExistsAsync c collection))
    (createCollectionAsync [_ request] (.createCollectionAsync c request))
    (deleteCollectionAsync [_ collection] (.deleteCollectionAsync c collection))))

(defn- points
  "Every PointStruct upserted into C and still stored."
  [^FakeQdrant c]
  (vals @(.-store c)))

(defn- value->clj [^io.qdrant.client.grpc.JsonWithInt$Value v]
  (cond
    (.hasStringValue v)  (.getStringValue v)
    (.hasIntegerValue v) (.getIntegerValue v)
    (.hasDoubleValue v)  (.getDoubleValue v)
    (.hasBoolValue v)    (.getBoolValue v)
    (.hasListValue v)    (mapv value->clj (.. v getListValue getValuesList))
    :else                nil))

(defn payloads
  "The payload of every stored point as a keyword-keyed map: exactly the
   fields the store wrote to qdrant."
  [c]
  (mapv (fn [^Points$PointStruct ps]
          (into {} (map (fn [[k v]] [(keyword k) (value->clj v)])) (.getPayloadMap ps)))
        (points c)))

(defn payload
  "The stored payload whose :id is ID, or nil."
  [c id]
  (some #(when (= id (:id %)) %) (payloads c)))

(defn point-vector
  "The stored vector of the point whose payload :id is ID, or nil."
  [c id]
  (some (fn [^Points$PointStruct ps]
          (when (= id (some-> (.getPayloadMap ps) (get "id") value->clj))
            (stored-vector ps)))
        (points c)))
