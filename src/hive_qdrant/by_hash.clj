(ns hive-qdrant.by-hash
  "One point per content hash, with its vector, in one round trip.

   A MatchAny filter over the hashes will not do: one hash may have thousands
   of points (18,624 measured on carto-snippets), so a page of any size could
   hold a single hash's copies and miss every other one. So each hash gets a
   query of its own with a limit of 1, all sent as one batch, each answered
   from the content-hash payload index."
  (:require [clj-qdrant.api :as q-api])
  (:import [io.qdrant.client WithPayloadSelectorFactory WithVectorsSelectorFactory]
           [io.qdrant.client.grpc Common$Filter Points$BatchResult Points$QueryPoints]
           [java.util List]
           [java.util.concurrent Future]))

;; SPDX-License-Identifier: MIT

(defn hash-query
  "The QueryPoints for one point of COLLECTION-NAME whose content-hash is H,
   with its vector and the payload FIELDS. Pure. It names no query vector, so
   qdrant answers a match and ranks nothing."
  ^Points$QueryPoints [collection-name fields h]
  (-> (Points$QueryPoints/newBuilder)
      (.setCollectionName ^String collection-name)
      (.setFilter ^Common$Filter (q-api/->filter {:must-keyword {:content-hash [h]}}))
      (.setLimit 1)
      (.setWithPayload (WithPayloadSelectorFactory/include ^List (vec fields)))
      (.setWithVectors (WithVectorsSelectorFactory/enable true))
      .build))

(defn points!
  "Boundary: IO. The raw points found for HASHES, at most one per distinct
   hash, from one queryBatch. CLIENT is a read view
   (`deadline/read-client`), so the call is reflective and carries its
   deadline. Throws what the RPC throws."
  [client collection-name hashes fields]
  (let [queries (mapv #(hash-query collection-name fields (str %)) (distinct hashes))]
    (if (empty? queries)
      []
      (into []
            (mapcat (fn [^Points$BatchResult r] (.getResultList r)))
            (.get ^Future (.queryBatchAsync (:client client) collection-name queries))))))
