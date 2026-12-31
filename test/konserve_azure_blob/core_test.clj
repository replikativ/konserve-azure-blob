(ns konserve-azure-blob.core-test
  (:require [clojure.core.async :refer [<!! go promise-chan put! thread]]
            [clojure.test :refer [deftest is testing]]
            [konserve-azure-blob.core :as azure]
            [konserve.binary :as binary]
            [konserve.compliance-test :refer [compliance-test
                                              conditional-write-compliance-test]]
            [konserve.core :as k]
            [konserve.gc :as gc]
            [konserve.impl.storage-layout :as layout]
            [konserve.secret :as secret]
            [konserve.store :as store])
  (:import [com.azure.core.credential AzureSasCredential]
           [com.azure.storage.blob.models BlobStorageException ListBlobsOptions]
           [com.azure.storage.blob.specialized BlobLeaseClientBuilder]
           [java.io InputStream StringReader]
           [java.nio ByteBuffer]
           [java.nio.charset StandardCharsets]
           [java.util Date UUID]))

(def emulator-base
  {:backend :azure-blob
   :connection-string "UseDevelopmentStorage=true"
   :container "konserve-test"})

(defn- test-spec []
  (assoc emulator-base :id (UUID/randomUUID)))

(defn- utf8-bytes [value]
  (.getBytes ^String value StandardCharsets/UTF_8))

(defn- string [value]
  (String. ^bytes value StandardCharsets/UTF_8))

(defn- exception-type [value]
  (some-> value ex-data :type))

(defn- generated-input-stream [size]
  (let [position (atom 0)]
    (proxy [InputStream] []
      (read
        ([]
         (if (= @position size)
           -1
           (let [value (mod @position 251)]
             (swap! position inc)
             value)))
        ([target offset length]
         (if (= @position size)
           -1
           (let [count (int (min length (- size @position)))]
             (dotimes [index count]
               (aset-byte ^bytes target (+ offset index)
                          (unchecked-byte (mod (+ @position index) 251))))
             (swap! position + count)
             count)))))))

(defn- stream-summary [^InputStream input]
  (let [buffer (byte-array (* 64 1024))]
    (loop [size 0
           checksum 0]
      (let [read (.read input buffer)]
        (if (= -1 read)
          {:size size :checksum checksum}
          (recur (+ size read)
                 (loop [index 0
                        checksum checksum]
                   (if (= index read)
                     checksum
                     (recur (inc index)
                            (mod (+ checksum (bit-and 0xff (aget buffer index)))
                                 1000000007))))))))))

(defn- expected-summary [size]
  (let [period 251
        period-sum (quot (* period (dec period)) 2)
        complete-periods (quot size period)
        remainder (rem size period)]
    {:size size
     :checksum (mod (+ (* complete-periods period-sum)
                       (quot (* remainder (dec remainder)) 2))
                    1000000007)}))

(deftest azurite-etag-cas-test
  (testing "Azurite enforces ETag If-Match compare-and-swap"
    (let [spec (test-spec)
          service (azure/service-client spec)
          container (.getBlobContainerClient service (:container spec))
          name (str "cas/" (UUID/randomUUID))]
      (.createIfNotExists container)
      (try
        (is (true? (azure/write-object! container name (utf8-bytes "v1") nil)))
        (let [{:keys [etag]} (azure/read-object container name)]
          (is (string? etag))
          (is (true? (azure/write-object! container name (utf8-bytes "v2") etag)))
          (is (false? (azure/write-object! container name (utf8-bytes "stale") etag))
              "the stale ETag must lose with HTTP 412")
          (is (= "v2" (string (:data (azure/read-object container name))))))
        (finally
          (.deleteIfExists (.getBlobClient container name)))))))

(deftest compliance-sync-test
  (let [spec (test-spec)]
    (store/delete-store spec {:sync? true})
    (let [konserve-store (store/create-store spec {:sync? true})]
      (try
        (compliance-test konserve-store)
        (finally
          (store/release-store spec konserve-store {:sync? true})
          (store/delete-store spec {:sync? true}))))))

(deftest compliance-async-test
  (let [spec (test-spec)]
    (<!! (store/delete-store spec {:sync? false}))
    (let [konserve-store (<!! (store/create-store spec {:sync? false}))]
      (try
        (compliance-test konserve-store)
        (finally
          (<!! (store/release-store spec konserve-store {:sync? false}))
          (<!! (store/delete-store spec {:sync? false})))))))

(deftest store-lifecycle-test
  (let [spec (test-spec)]
    (store/delete-store spec {:sync? true})
    (is (false? (store/store-exists? spec {:sync? true})))
    (is (thrown-with-msg? Exception #"does not exist"
                          (store/connect-store spec {:sync? true})))
    (let [konserve-store (store/create-store spec {:sync? true})]
      (is (true? (store/store-exists? spec {:sync? true})))
      (is (thrown-with-msg? Exception #"already exists"
                            (store/create-store spec {:sync? true})))
      (store/release-store spec konserve-store {:sync? true}))
    (store/delete-store spec {:sync? true})
    (is (false? (store/store-exists? spec {:sync? true})))))

(deftest async-delete-reports-completion-test
  (let [spec (test-spec)
        konserve-store (store/create-store spec {:sync? true})]
    (k/assoc konserve-store :key :value {:sync? true})
    (store/release-store spec konserve-store {:sync? true})
    (<!! (store/delete-store spec))
    (is (false? (store/store-exists? spec {:sync? true})))))

(deftest multiple-stores-share-container-test
  (let [spec-a (test-spec)
        spec-b (test-spec)
        store-a (store/create-store spec-a {:sync? true})
        store-b (store/create-store spec-b {:sync? true})]
    (try
      (k/assoc store-a :key :a {:sync? true})
      (k/assoc store-b :key :b {:sync? true})
      (is (= :a (k/get store-a :key nil {:sync? true})))
      (is (= :b (k/get store-b :key nil {:sync? true})))
      (store/delete-store spec-a {:sync? true})
      (is (false? (store/store-exists? spec-a {:sync? true})))
      (is (true? (store/store-exists? spec-b {:sync? true})))
      (is (= :b (k/get store-b :key nil {:sync? true})))
      (finally
        (store/release-store spec-a store-a {:sync? true})
        (store/release-store spec-b store-b {:sync? true})
        (store/delete-store spec-a {:sync? true})
        (store/delete-store spec-b {:sync? true})))))

(deftest optimistic-locking-concurrent-test
  (let [spec (assoc (test-spec) :config {:optimistic-locking-retries 100})
        initial-store (store/create-store spec {:sync? true})
        workers 5
        increments 10]
    (k/assoc initial-store :counter 0 {:sync? true})
    (store/release-store spec initial-store {:sync? true})
    (try
      (let [jobs (doall
                  (for [_ (range workers)]
                    (future
                      (let [worker-store (store/connect-store spec {:sync? true})]
                        (try
                          (dotimes [_ increments]
                            (k/update-in worker-store [:counter] inc {:sync? true}))
                          (finally
                            (store/release-store spec worker-store {:sync? true})))))))]
        (doseq [job jobs] @job)
        (let [result-store (store/connect-store spec {:sync? true})]
          (try
            (is (= (* workers increments)
                   (k/get result-store :counter nil {:sync? true})))
            (finally
              (store/release-store spec result-store {:sync? true})))))
      (finally
        (store/delete-store spec {:sync? true})))))

(deftest read-miss-safe-test
  (let [spec (test-spec)
        konserve-store (azure/connect-store (dissoc spec :backend) :opts {:sync? true})]
    (try
      (is (satisfies? layout/PReadMissSafe (:backing konserve-store)))
      (is (= ::missing (k/get konserve-store :absent ::missing {:sync? true})))
      (finally
        (store/delete-store spec {:sync? true})))))

(deftest async-bget-awaits-callback-test
  (let [spec (test-spec)
        konserve-store (store/create-store spec {:sync? true})]
    (try
      (k/bassoc konserve-store :binary "callback-value" {:sync? true})
      (let [result (<!! (k/bget konserve-store
                                :binary
                                (fn [{:keys [input-stream]}]
                                  (go (slurp input-stream)))
                                {:sync? false :streaming? true}))]
        (is (= "callback-value" result))
        (is (string? result)
            "one take must return the callback value, not another channel"))
      (let [failure (<!! (k/bget konserve-store
                                 :binary
                                 (fn [_]
                                   (doto (promise-chan)
                                     (put! (ex-info "callback failed"
                                                    {:type :callback-failure}))))
                                 {:sync? false :streaming? true}))]
        (is (= :callback-failure (exception-type failure))))
      (finally
        (store/release-store spec konserve-store {:sync? true})
        (store/delete-store spec {:sync? true})))))

(deftest bounded-streaming-binary-test
  (let [spec (test-spec)
        konserve-store (store/create-store spec {:sync? true})
        size (* 8 1024 1024)]
    (try
      (is (satisfies? layout/PStreamingBinaryWrite
                      (layout/-create-blob (:backing konserve-store)
                                           "streaming-probe.ksv"
                                           {:sync? true})))
      (is (true? (k/bassoc konserve-store :large-stream
                           (generated-input-stream size)
                           {:sync? true})))
      (is (= (expected-summary size)
             (<!! (k/bget konserve-store
                          :large-stream
                          (fn [{:keys [input-stream]}]
                            (thread (stream-summary input-stream)))
                          {:sync? false :streaming? true}))))
      (finally
        (store/release-store spec konserve-store {:sync? true})
        (store/delete-store spec {:sync? true})))))

(deftest reader-input-stream-preserves-unicode-test
  (let [spec (test-spec)
        konserve-store (store/create-store spec {:sync? true})
        value "emoji: 😀 and ����"]
    (try
      (k/bassoc konserve-store :unicode-reader (StringReader. value) {:sync? true})
      (is (= value
             (String. ^bytes (k/bget konserve-store
                                     :unicode-reader
                                     (binary/to-bytes {:sync? true})
                                     {:sync? true})
                      StandardCharsets/UTF_8)))
      (finally
        (store/release-store spec konserve-store {:sync? true})
        (store/delete-store spec {:sync? true})))))

(deftest corrupt-metadata-size-is-rejected-test
  (let [spec (test-spec)
        konserve-store (store/create-store spec {:sync? true})
        service (azure/service-client spec)
        container (.getBlobContainerClient service (:container spec))]
    (try
      (k/assoc konserve-store :victim {:small true} {:sync? true})
      (let [prefix (str (azure/spec->store-path spec) "/")
            options (doto (ListBlobsOptions.) (.setPrefix prefix))
            name (->> (.iterator (.listBlobs container options nil))
                      iterator-seq
                      (map #(.getName %))
                      (filter #(.endsWith ^String % ".ksv"))
                      first)
            object (azure/read-object container name)
            bytes ^bytes (:data object)]
        (.putInt (ByteBuffer/wrap bytes) 4 (* 1024 1024 1024))
        (azure/write-object! container name bytes nil)
        (let [failure (try
                        (k/get konserve-store :victim nil {:sync? true})
                        nil
                        (catch Exception e e))]
          (is (= :invalid-blob-layout (exception-type failure)))))
      (finally
        (store/release-store spec konserve-store {:sync? true})
        (store/delete-store spec {:sync? true})))))

(deftest etag-cache-does-not-retain-read-keys-test
  (let [spec (assoc (test-spec) :config {:optimistic-locking-retries 10})
        konserve-store (store/create-store spec {:sync? true})]
    (try
      (doseq [key (range 50)]
        (k/assoc konserve-store key key {:sync? true}))
      (doseq [key (range 50)]
        (is (= key (k/get konserve-store key nil {:sync? true}))))
      (is (empty? @(:etag-cache (:backing konserve-store))))
      (finally
        (store/release-store spec konserve-store {:sync? true})
        (store/delete-store spec {:sync? true})))))

(deftest stale-read-does-not-condition-full-overwrite-test
  (let [spec (assoc (test-spec) :config {:optimistic-locking-retries 3})
        store-a (store/create-store spec {:sync? true})
        store-b (store/connect-store spec {:sync? true})]
    (try
      (k/assoc store-a :key :v1 {:sync? true})
      (is (= :v1 (k/get store-a :key nil {:sync? true})))
      (k/assoc store-b :key :v2 {:sync? true})
      (is (= [nil :v3] (k/assoc store-a :key :v3 {:sync? true})))
      (is (= :v3 (k/get store-b :key nil {:sync? true})))
      (finally
        (store/release-store spec store-a {:sync? true})
        (store/release-store spec store-b {:sync? true})
        (store/delete-store spec {:sync? true})))))

(deftest connection-string-credentials-test
  (let [calls (atom 0)
        value (:connection-string emulator-base)
        ref (secret/from-fn #(do (swap! calls inc) value))
        spec (assoc (test-spec) :connection-string ref)
        opts {:sync? true}]
    (is (store/-secret-aware? :azure-blob))
    (is (identical? (azure/service-client emulator-base)
                    (azure/service-client {:connection-string (secret/secret value)})))
    (let [created (store/create-store spec opts)]
      (try
        (is (= 1 @calls))
        (is (not (.contains (pr-str created) value)))
        (k/assoc created :key :value opts)
        (finally (store/release-store spec created opts))))
    (is (= 1 @calls))
    (try
      (let [connected (store/connect-store spec opts)]
        (try
          (is (= 2 @calls))
          (is (= :value (k/get connected :key nil opts)))
          (finally (store/release-store spec connected opts))))
      (finally (store/delete-store spec opts)))
    (is (not (store/store-exists? spec opts)))))

(deftest connection-string-rotation-test
  (let [value (atom "UseDevelopmentStorage=true")
        spec {:connection-string (secret/from-fn #(deref value))}
        original (azure/service-client spec)]
    (reset! value "UseDevelopmentStorage=true;DevelopmentStorageProxyUri=http://localhost")
    (is (not (identical? original (azure/service-client spec))))
    (reset! value "invalid-example")
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Invalid Azure Blob connection string"
                          (azure/service-client spec)))
    (is (identical? original (azure/service-client (assoc spec :service-client original))))
    (is (thrown? clojure.lang.ExceptionInfo
                 (azure/service-client {:connection-string (secret/data-ref {:env "EXAMPLE"})})))))

(deftest caches-and-queues-are-bounded-test
  (azure/clear-client-cache!)
  (try
    (is (thrown? Exception (azure/service-client {})))
    (is (zero? (azure/client-cache-size))
        "failed client construction must not poison the cache")
    (let [credential (AzureSasCredential. "sig=test")]
      (doseq [port (range 20000 (+ 20000 azure/max-cached-clients 10))]
        (azure/service-client {:endpoint (str "http://127.0.0.1:" port)
                               :credential credential}))
      (is (= azure/max-cached-clients (azure/client-cache-size))))
    (is (= azure/io-queue-capacity
           (:queue-capacity (azure/io-executor-stats))))
    (finally
      (azure/clear-client-cache!))))

(deftest backing-key-listing-is-realized-test
  (let [spec (test-spec)
        konserve-store (store/create-store spec {:sync? true})]
    (try
      (k/assoc konserve-store :key :value {:sync? true})
      (is (vector? (layout/-keys (:backing konserve-store) {:sync? true})))
      (finally
        (store/release-store spec konserve-store {:sync? true})
        (store/delete-store spec {:sync? true})))))

(deftest incomplete-write-error-omits-payload-test
  (let [spec (test-spec)
        konserve-store (store/create-store spec {:sync? true})
        blob (layout/-create-blob (:backing konserve-store)
                                  "incomplete.ksv"
                                  {:sync? true})
        secret (utf8-bytes "payload-that-must-not-appear-in-errors")]
    (try
      (layout/-write-header blob secret {:sync? true})
      (let [failure (try
                      (layout/-sync blob {:sync? true :config {}})
                      nil
                      (catch Exception e e))
            error-data (ex-data failure)]
        (is (instance? Exception failure))
        (is (= {:header {:present? true :bytes (alength secret)}}
               (:components error-data)))
        (is (not (contains? error-data :data)))
        (is (not (.contains (pr-str error-data)
                            "payload-that-must-not-appear-in-errors"))))
      (finally
        (layout/-close blob {:sync? true})
        (store/release-store spec konserve-store {:sync? true})
        (store/delete-store spec {:sync? true})))))

(deftest azure-conditional-write-test
  (testing "the `:expected-revision` contract against a real Azure Blob endpoint.

            This backing answers `:global`, and it can: the comparison is Azure's
            own If-Match, evaluated by the service, not a lock local to a heap or
            a host. Running konserve's shared contract against a live endpoint is
            the only thing standing between that claim and a deployment trusting
            it -- a backing that declares a domain it cannot honour is worse than
            one that declares none, because the caller believes it is fenced."
    (let [spec (test-spec)
          _    (try (store/delete-store spec {:sync? true}) (catch Exception _ nil))
          s    (store/create-store spec {:sync? true})]
      (try
        (is (= :global (k/conditional-write-domain s))
            "Azure evaluates the precondition, so the domain reaches every writer")
        (is (k/conditional-dissoc? s) "the contract must not pass by refusing deletes")
        (conditional-write-compliance-test s)
        (finally
          (store/release-store spec s {:sync? true})
          (try (store/delete-store spec {:sync? true}) (catch Exception _ nil)))))))

(deftest conditional-delete-keeps-a-newer-value-test
  (testing "another writer replaces or deletes the key after konserve read it for a
            conditional delete and before Azure deletes. konserve's own check has
            passed by then, so only the condition of the request can refuse."
    (let [spec (test-spec)
          opts {:sync? true}
          s (store/create-store spec opts)
          other (store/connect-store spec opts)
          delete-object-conditional! @#'azure/delete-object-conditional!]
      (try
        (doseq [sync? [true false]
                [change meanwhile] {:replaced #(k/assoc other % :newer opts)
                                    :deleted #(k/dissoc other % opts)}
                :let [key [:contested sync? change]
                      delete! (fn [rev]
                                (try (let [r (k/dissoc s key {:sync? sync? :expected-revision rev})]
                                       (if sync? r (<!! r)))
                                     (catch Exception e e)))]]
          (k/assoc s key :read opts)
          (let [rev (k/revision s key opts)
                refusal (with-redefs-fn {#'azure/delete-object-conditional!
                                         (fn [& args]
                                           (meanwhile key)
                                           (apply delete-object-conditional! args))}
                          #(delete! rev))]
            (is (= :konserve/revision-mismatch (exception-type refusal)))
            (is (not (contains? (ex-data refusal) :actual))
                "a 412 does not tell whether the blob is gone"))
          (when (= :replaced change)
            (is (= :newer (k/get s key nil opts)))
            (is (true? (delete! (k/revision s key opts)))))
          (is (false? (k/exists? s key opts)))
          (k/assoc s key :again (assoc opts :expected-revision k/absent))
          (is (= :again (k/get s key nil opts)) "the delete left nothing behind")
          (is (empty? @(:etag-cache (:backing s)))))
        (finally
          (store/release-store spec s opts)
          (store/release-store spec other opts)
          (store/delete-store spec opts))))))

(deftest conditional-delete-reports-other-refusals-as-errors-test
  (let [spec (test-spec)
        container (.getBlobContainerClient (azure/service-client spec) (:container spec))
        name (str "leased/" (UUID/randomUUID))
        delete! @#'azure/delete-object-conditional!
        error-code (fn [container etag]
                     (try (delete! container name etag)
                          (catch BlobStorageException e (str (.getErrorCode e)))))]
    (.createIfNotExists container)
    (azure/write-object! container name (utf8-bytes "v1") nil)
    (let [{:keys [etag]} (azure/read-object container name)
          lease (-> (BlobLeaseClientBuilder.)
                    (.blobClient (.getBlobClient container name))
                    (.buildClient))]
      (.acquireLease lease -1)
      (is (= "LeaseIdMissing" (error-code container etag)) "a 412, but the blob did not change")
      (.releaseLease lease)
      (is (= :deleted (delete! container name etag)))
      (is (= :changed (delete! container name etag)) "Azurite's 412 for a missing blob")
      (is (= "ContainerNotFound"
             (error-code (.getBlobContainerClient (azure/service-client spec) "no-such-container") etag))
          "a 404, but not of the blob"))))

(deftest azure-refuses-a-precondition-it-cannot-build-test
  (testing "an `:expected-revision` with no ETag to fence against must be REFUSED.

            Writing unconditionally there would hand back a knob that reads as
            handled: the caller asked for a compare-and-set and would get a plain
            overwrite. Asserted at the blob, not through the store, because
            konserve performs the write's own header read and so always supplies
            an ETag on the public path -- the guard is defensive, and the only
            honest way to cover it is to construct the state it defends against."
    (let [spec (test-spec)
          _    (try (store/delete-store spec {:sync? true}) (catch Exception _ nil))
          st   (store/create-store spec {:sync? true})]
      (try
        (k/assoc st :some-key {:v 1} {:sync? true})
        (let [backing (:backing st)
              ;; A blob that has read nothing: no ETag of its own, none cached.
              blob (layout/-create-blob backing :some-key {:sync? true})
              _    (reset! (:etag-cache backing) {})
              bytes (fn [n] (byte-array (repeat n (byte 1))))
              _    (reset! (:data blob) {:header (bytes 8) :meta (bytes 4) :value (bytes 4)})
              r    (try (layout/-sync blob {:sync? true :expected-revision "no-etag-was-read"})
                        (catch Exception e e))]
          (is (= :konserve/conditional-write-unsupported (:type (ex-data r)))
              "refuses rather than silently writing unconditionally"))
        (is (= {:v 1} (k/get st :some-key nil {:sync? true}))
            "and the refused write left the stored value untouched")
        (finally
          (store/release-store spec st {:sync? true})
          (try (store/delete-store spec {:sync? true}) (catch Exception _ nil)))))))

;; ---------------------------------------------------------------------------
;; Paged key listing, conditional deletes and Blob Batch deletion, as
;; konserve.gc/sweep! uses them.

(defn- put-raw-blob!
  "Write a blob directly under the store's prefix, bypassing konserve."
  [konserve-store store-key]
  (let [{:keys [container-client store-path]} (:backing konserve-store)]
    (azure/write-object! container-client (str store-path "/" store-key)
                         (utf8-bytes "raw") nil)))

(defn- raw-blob-exists? [konserve-store store-key]
  (let [{:keys [container-client store-path]} (:backing konserve-store)]
    (.exists (.getBlobClient container-client (str store-path "/" store-key)))))

(defn- collect-pages
  "Every page of a full paged scan, in order."
  [backing limit sync?]
  (loop [cursor nil pages []]
    (let [env {:sync? sync? :limit limit}
          page (if sync?
                 (layout/-key-page-blobs backing cursor env)
                 (<!! (layout/-key-page-blobs backing cursor env)))
          pages (conj pages page)]
      (when (instance? Throwable page) (throw page))
      (if-let [cursor (:cursor page)]
        (if (< (count pages) 1000)
          (recur cursor pages)
          (throw (ex-info "paged scan did not terminate" {:pages (count pages)})))
        pages))))

(deftest key-page-blobs-test
  (let [spec (test-spec)
        other-spec (test-spec)
        konserve-store (store/create-store spec {:sync? true})
        other-store (store/create-store other-spec {:sync? true})
        backing (:backing konserve-store)]
    (try
      (testing "an empty store is one terminal, empty page"
        (doseq [sync? [true false]]
          (is (= [{:keys [] :cursor nil}] (collect-pages backing 3 sync?)))))
      (doseq [i (range 7)]
        (k/assoc konserve-store [:key i] i {:sync? true}))
      ;; A konserve staging artifact and a foreign object under the same prefix,
      ;; and another store in the same container.
      (put-raw-blob! konserve-store "staged.ksv.new")
      (put-raw-blob! konserve-store "foreign.txt")
      (k/assoc other-store :other :value {:sync? true})
      (doseq [sync? [true false]]
        (testing (str "pages enumerate exactly the physical keys of -keys, sync? " sync?)
          (let [all-keys (layout/-keys backing {:sync? true})
                pages (collect-pages backing 3 sync?)
                paged (mapcat :keys pages)]
            (is (= 8 (count all-keys)) "seven values and the staging artifact")
            (is (some #{"staged.ksv.new"} all-keys))
            (is (<= 3 (count pages)) "the limit forces several pages")
            (is (every? #(<= (count (:keys %)) 3) pages) "no page exceeds the limit")
            (is (= (count all-keys) (count paged)) "no key is repeated")
            (is (= (set all-keys) (set paged)))
            (is (nil? (:cursor (peek pages))) "the scan ends with a nil cursor")
            (is (every? some? (map :cursor (pop pages))) "only the last page ends it"))))
      (testing "a page whose objects are all filtered out is empty but not terminal"
        ;; At one object per page, the store marker and the foreign object each
        ;; fill a page that has no konserve key.
        (let [pages (collect-pages backing 1 true)]
          (is (some #(and (empty? (:keys %)) (some? (:cursor %))) pages))
          (is (= (set (layout/-keys backing {:sync? true})) (set (mapcat :keys pages))))))
      (testing "the default limit lists a small store in one page"
        (let [page (layout/-key-page-blobs backing nil {:sync? true})]
          (is (= 8 (count (:keys page))))
          (is (nil? (:cursor page)))))
      (testing "the store-level page API reads logical metadata page by page"
        (is (k/paged-keys? konserve-store))
        (let [page (k/key-page konserve-store nil {:sync? true :limit 4})]
          (is (<= (count (:keys page)) 4))
          (is (some? (:cursor page)))))
      (finally
        (store/release-store spec konserve-store {:sync? true})
        (store/release-store other-spec other-store {:sync? true})
        (store/delete-store spec {:sync? true})
        (store/delete-store other-spec {:sync? true})))))

(deftest batch-delete-blobs-test
  (let [spec (test-spec)
        konserve-store (store/create-store spec {:sync? true})
        backing (:backing konserve-store)]
    (try
      (testing "deleted and missing keys both count as deleted, sync and async"
        (doseq [sync? [true false]]
          (let [present (mapv #(str "present-" sync? "-" % ".ksv") (range 3))
                missing (str "missing-" sync? ".ksv")]
            (doseq [key present] (put-raw-blob! konserve-store key))
            (let [env {:sync? sync?}
                  result (if sync?
                           (layout/-batch-delete-blobs backing (conj present missing) env)
                           (<!! (layout/-batch-delete-blobs backing (conj present missing) env)))]
              (is (= {:deleted (set (conj present missing)) :failed {}} result))
              (is (not-any? #(raw-blob-exists? konserve-store %) present))))))
      (testing "an empty request makes no batch and accounts for nothing"
        (is (= {:deleted #{} :failed {}}
               (layout/-batch-delete-blobs backing [] {:sync? true}))))
      (testing "more keys than one Blob Batch accepts are split into several requests"
        (let [keys (mapv #(str "many-" % ".ksv") (range (+ azure/max-batch-size 44)))
              submitted (atom [])
              delete-batch! @#'azure/delete-batch!]
          (doseq [key keys] (put-raw-blob! konserve-store key))
          (with-redefs-fn {#'azure/delete-batch!
                           (fn [client container names]
                             (swap! submitted conj (count names))
                             (delete-batch! client container names))}
            #(is (= {:deleted (set keys) :failed {}}
                    (layout/-batch-delete-blobs backing keys {:sync? true}))))
          (is (= [azure/max-batch-size 44] @submitted))
          (is (empty? (layout/-keys backing {:sync? true})))))
      (testing "a sub-request the service refuses is reported failed, not deleted"
        (let [leased "leased.ksv"
              other "unleased.ksv"
              _ (put-raw-blob! konserve-store leased)
              _ (put-raw-blob! konserve-store other)
              {:keys [container-client store-path]} backing
              lease (-> (BlobLeaseClientBuilder.)
                        (.blobClient (.getBlobClient container-client (str store-path "/" leased)))
                        (.buildClient))]
          (.acquireLease lease -1)
          (try
            (let [{:keys [deleted failed]}
                  (layout/-batch-delete-blobs backing [leased other] {:sync? true})]
              (is (= #{other} deleted))
              (is (= #{leased} (set (keys failed))))
              (is (= 412 (:status (get failed leased))))
              (is (string? (:error-code (get failed leased))))
              (is (raw-blob-exists? konserve-store leased) "the leased blob survives"))
            (finally
              (.releaseLease lease)))))
      (testing "another 404, such as a missing container, is a failure"
        (with-redefs-fn {#'azure/delete-batch!
                         (fn [_ _ names]
                           (into {} (map (fn [name] [name {:status 404 :error-code "ContainerNotFound"}])) names))}
          #(let [{:keys [deleted failed]} (azure/delete-objects! nil nil ["a" "b"])]
             (is (empty? deleted))
             (is (= #{"a" "b"} (set (keys failed))))
             (is (= "ContainerNotFound" (:error-code (get failed "a")))))))
      (testing "a failed batch request throws, unless earlier requests confirmed outcomes"
        (let [boom (ex-info "connection reset" {})
              names (mapv #(str "n" %) (range (+ (* 2 azure/max-batch-size) 3)))]
          (with-redefs-fn {#'azure/delete-batch! (fn [_ _ _] (throw boom))}
            #(is (identical? boom (try (azure/delete-objects! nil nil names)
                                       (catch Exception e e)))))
          (let [calls (atom 0)]
            (with-redefs-fn {#'azure/delete-batch!
                             (fn [_ _ chunk]
                               (if (= 1 (swap! calls inc))
                                 (into {} (map (fn [name] [name {:status 202}])) chunk)
                                 (throw boom)))}
              #(let [{:keys [deleted failed]} (azure/delete-objects! nil nil names)]
                 (is (= (set (take azure/max-batch-size names)) deleted)
                     "the first request's confirmed deletions are kept")
                 (is (= (set (drop azure/max-batch-size names)) (set (keys failed)))
                     "the failed request's and the unsubmitted names are failed")
                 (is (= {:status nil :error-code nil :message "connection reset" :outcome :unknown}
                        (get failed (peek names))))))
            (is (= 2 @calls) "no request follows the failed one"))
          (testing "within one chunk, when a resubmission fails"
            (let [calls (atom 0)]
              (with-redefs-fn {#'azure/delete-batch!
                               (fn [_ _ chunk]
                                 (if (= 1 (swap! calls inc))
                                   {"a" {:status 202} "b" {:status 503 :error-code "ServerBusy"}}
                                   (throw boom)))}
                #(is (= {:deleted #{"a"}
                         :failed {"b" {:status nil :error-code nil :message "connection reset"
                                       :outcome :unknown}}}
                        (azure/delete-objects! nil nil ["a" "b"]))
                     "the first attempt's deletion is kept"))))))
      (testing "transiently failed sub-requests are resubmitted, a bounded number of times"
        (let [calls (atom [])]
          (with-redefs-fn {#'azure/delete-batch!
                           (fn [_ _ names]
                             (swap! calls conj (set names))
                             (into {} (map (fn [name]
                                             [name (case name
                                                     "ok" {:status 202}
                                                     "flaky" (if (= 1 (count @calls))
                                                               {:status 503 :error-code "ServerBusy"}
                                                               {:status 202})
                                                     "busy" {:status 503 :error-code "ServerBusy"})]))
                                   names))}
            #(is (= {:deleted #{"ok" "flaky"}
                     :failed {"busy" {:status 503 :error-code "ServerBusy" :attempts 3}}}
                    (azure/delete-objects! nil nil ["ok" "flaky" "busy"]))))
          (is (= [#{"ok" "flaky" "busy"} #{"flaky" "busy"} #{"busy"}] @calls))))
      (testing "the store advertises native batch deletion"
        (is (k/batch-delete-capable? konserve-store)))
      (finally
        (store/release-store spec konserve-store {:sync? true})
        (store/delete-store spec {:sync? true})))))

(defn- sweep-through-pages!
  "Run konserve.gc/sweep! with small pages, refusing any full listing, and
   return {:deleted .. :pages n :conditional-deletes n}."
  [konserve-store whitelist sync?]
  (let [pages (atom 0)
        conditional-deletes (atom 0)
        list-object-page @#'azure/list-object-page
        delete-object-conditional! @#'azure/delete-object-conditional!]
    (with-redefs-fn {#'azure/list-object-names
                     (fn [& _] (throw (ex-info "full listing during a paged sweep" {})))
                     #'azure/list-object-page
                     (fn [& args] (swap! pages inc) (apply list-object-page args))
                     #'azure/delete-object-conditional!
                     (fn [& args]
                       (swap! conditional-deletes inc)
                       (apply delete-object-conditional! args))}
      (fn []
        (let [cutoff (Date. (+ (System/currentTimeMillis) 1000))
              opts {:sync? sync? :page-size 2}
              deleted (if sync?
                        (gc/sweep! konserve-store whitelist cutoff 3 opts)
                        (<!! (gc/sweep! konserve-store whitelist cutoff 3 opts)))]
          (when (instance? Throwable deleted) (throw deleted))
          {:deleted deleted :pages @pages :conditional-deletes @conditional-deletes})))))

(deftest gc-sweep-uses-pages-and-conditional-deletes-test
  (doseq [sync? [true false]]
    (testing (str "sync? " sync?)
      (let [spec (test-spec)
            konserve-store (store/create-store spec {:sync? true})
            reachable #{[:root] [:node 1] [:node 3]}
            unreachable #{[:node 0] [:node 2] [:node 4] [:node 5] [:node 6] [:garbage]}]
        (try
          (doseq [key (concat reachable unreachable)]
            (k/assoc konserve-store key {:value key} {:sync? true}))
          (let [{:keys [deleted pages conditional-deletes]}
                (sweep-through-pages! konserve-store reachable sync?)]
            (is (= unreachable deleted) "exactly the unreachable keys are deleted")
            (is (<= 5 pages) "nine keys at two per page take at least five pages")
            (is (= (count unreachable) conditional-deletes)))
          (is (= reachable (set (map :key (k/keys konserve-store {:sync? true})))))
          (doseq [key reachable]
            (is (= {:value key} (k/get konserve-store key nil {:sync? true}))))
          (is (true? (store/store-exists? spec {:sync? true}))
              "the store marker is not a key and survives the sweep")
          (finally
            (store/release-store spec konserve-store {:sync? true})
            (store/delete-store spec {:sync? true})))))))

(deftest nested-store-path-is-not-part-of-the-parent-test
  (let [parent-path (str "parent-" (UUID/randomUUID))
        parent-spec (assoc (test-spec) :store-path parent-path)
        child-spec (assoc (test-spec) :store-path (str parent-path "/child"))
        parent (store/create-store parent-spec {:sync? true})
        child (store/create-store child-spec {:sync? true})]
    (try
      (k/assoc parent :shared :parent {:sync? true})
      (k/assoc child :shared :child {:sync? true})
      (k/assoc child :child-only :child {:sync? true})
      (testing "a nested store's objects are neither keys nor pages of the parent"
        (let [parent-keys (layout/-keys (:backing parent) {:sync? true})]
          (is (= 1 (count parent-keys)))
          (doseq [sync? [true false]]
            (is (= (set parent-keys)
                   (set (mapcat :keys (collect-pages (:backing parent) 1 sync?))))))))
      (testing "sweeping the parent leaves the nested store alone"
        (let [{:keys [deleted]} (sweep-through-pages! parent #{} true)]
          (is (= #{:shared} deleted)))
        (is (= :child (k/get child :shared nil {:sync? true})))
        (is (= :child (k/get child :child-only nil {:sync? true}))))
      (testing "deleting the parent store leaves the nested store alone"
        (store/delete-store parent-spec {:sync? true})
        (is (true? (store/store-exists? child-spec {:sync? true})))
        (is (= :child (k/get child :shared nil {:sync? true}))))
      (finally
        (store/release-store parent-spec parent {:sync? true})
        (store/release-store child-spec child {:sync? true})
        (store/delete-store parent-spec {:sync? true})
        (store/delete-store child-spec {:sync? true})))))

(deftest request-limits-test
  (testing "Blob Batch takes at most 256 sub-requests"
    (is (= 256 azure/max-batch-size)))
  (testing "a page asks List Blobs for at most 5000 names, and at least one"
    (let [requested (atom [])
          spec (test-spec)
          konserve-store (store/create-store spec {:sync? true})]
      (try
        (with-redefs-fn {#'azure/list-object-page
                         (fn [_ _ _ limit] (swap! requested conj limit) {:names [] :cursor nil})}
          #(doseq [limit [6000 5000 0 nil]]
             (layout/-key-page-blobs (:backing konserve-store) nil {:sync? true :limit limit})))
        (is (= [5000 5000 1 1000] @requested))
        (finally
          (store/release-store spec konserve-store {:sync? true})
          (store/delete-store spec {:sync? true}))))))

(deftest unapproved-connection-reference-test
  (let [spec (assoc (test-spec) :connection-string (secret/data-ref {:env "EXAMPLE"}))]
    (doseq [operation [store/create-store store/connect-store store/store-exists? store/delete-store]]
      (is (= ::secret/ref-not-approved
             (exception-type (try (operation spec {:sync? true})
                                  (catch Exception e e)))))
      (is (= ::secret/ref-not-approved
             (exception-type (<!! (operation spec {:sync? false}))))))))
