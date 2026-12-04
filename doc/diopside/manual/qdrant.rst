.. index::
   single: Document search
   pair: Configuration; Qdrant

.. highlight:: rst

.. _qdrant:

Document search
===============

EOS can index the text of replica documents into an external `Qdrant
<https://qdrant.tech>`_ service, or into OpenSearch, and search that index
for a caller. The MGM is the only search endpoint. By default each FST scores
the text with BM25 and Qdrant stores those sparse vectors. With the OpenSearch
backend the FST sends the chunk text and OpenSearch scores it. An embedding
model is used only when the ranker is set to ``embed``. The MGM asks the
index for the nearest chunks and returns a hit only after the caller's
identity is allowed to read the file. The index does not see the caller, the
path, or the ACL.

An empty ``mgmofs.qdrant_endpoint`` leaves the feature off. Indexing runs only
when that endpoint is set and ``space.qdrant.index`` is enabled on the
``default`` space. Search stays available after indexing is switched off, as
long as the endpoint is set. The embedding endpoint is required only
for ``qdrant_ranker embed``.

MGM configuration
-----------------

Add the endpoint to ``/etc/xrd.cf.mgm``. Changing these keys requires an MGM
restart. The API key is not written to the log and is not returned to clients.

.. code-block:: text

   mgmofs.qdrant_backend qdrant
   mgmofs.qdrant_endpoint http://qdrant.example:6333
   mgmofs.qdrant_apikey <secret>
   mgmofs.qdrant_collection eos
   mgmofs.qdrant_ranker bm25
   mgmofs.qdrant_overfetch 5
   mgmofs.qdrant_maxbytes 32M
   mgmofs.qdrant_docling http://127.0.0.1:5001
   mgmofs.qdrant_docling_suffixes pdf,pptx

To use an embedding model instead of BM25, set the ranker and the three
embedder values. ``embed_endpoint`` is the HTTPS URL of an OpenAI-compatible
service. ``embed_model`` is the model id that service expects.
``embed_token`` is the bearer token. EOS sends it as
``Authorization: Bearer`` and does not write it to the log.

.. code-block:: text

   mgmofs.qdrant_ranker embed
   mgmofs.embed_endpoint https://aigw.cern.ch
   mgmofs.embed_model e5-large-v2
   mgmofs.embed_token <secret>

.. epigraph::

   ================================ ================================================================
   Key                              Meaning
   ================================ ================================================================
   ``qdrant_backend``               ``qdrant`` (default) or ``opensearch``. Any other value stays
                                    ``qdrant``.
   ``qdrant_endpoint``              Index REST endpoint. Required. A missing scheme becomes
                                    ``http://``. For OpenSearch this is the cluster URL.
   ``qdrant_apikey``                Credential for the index. It is not sent to the embedder.
                                    Qdrant receives it as ``api-key``. For OpenSearch a
                                    ``user:password`` value is sent as HTTP Basic, a value
                                    that already starts with ``Basic``, ``Bearer``, or
                                    ``ApiKey`` is sent as that ``Authorization`` header, and
                                    any other value is sent as ``Authorization: ApiKey``.
   ``qdrant_collection``            Qdrant collection, or the OpenSearch index name. Default
                                    ``eos``. Created on the first upsert. OpenSearch receives
                                    the name in lower case. Use one name per EOS instance.
   ``qdrant_ranker``                ``bm25`` (default) or ``embed``. BM25 is computed on each FST.
   ``embed_endpoint``               Embedding URL, used only when the ranker is ``embed``.
                                    ``https://`` is kept. A missing scheme becomes ``http://``.
                                    If the value does not contain ``embeddings``,
                                    ``/v1/embeddings`` is appended.
   ``embed_model``                  Model name sent to the embedder. Default ``text-embedding``.
   ``embed_token``                  Bearer token sent only to the embedder. Optional. A value that
                                    already starts with ``Bearer`` is sent unchanged.
   ``qdrant_overfetch``             Candidates requested per result slot. Default ``5``, at least 1.
   ``qdrant_maxbytes``              Largest file accepted for indexing. Default ``32M``.
   ``qdrant_docling``               Docling Serve base URL on each FST. Empty keeps the built-in
                                    readers. ``127.0.0.1`` is the FST host, not the MGM.
   ``qdrant_docling_suffixes``      Empty uses the default: every PDF, and a docx only when
                                    the built-in reader finds no text. ``*`` sends every indexed
                                    file. A list such as ``pdf,pptx`` sends only those suffixes.
   ================================ ================================================================

BM25 and embedding points use different Qdrant vector types. Switching
``qdrant_ranker``, or changing ``embed_model``, needs a new
``qdrant_collection``. The catalog records the file checksum only, so an
existing collection is not rebuilt.

OpenSearch keeps one index for both rankers. BM25 stores the chunk text.
The embed ranker adds a ``knn_vector`` field on the first embedding upsert.
A later embedding of a different dimension needs a new index name. Give that
index the instance name, for example ``eoshome`` or ``eosatlas``. The catalog
records only the checksum, so a file already indexed on Qdrant is not copied
when the backend changes. New and modified files are indexed into OpenSearch.

.. code-block:: text

   mgmofs.qdrant_backend opensearch
   mgmofs.qdrant_endpoint https://opensearch.example:9200
   mgmofs.qdrant_apikey indexer:secret
   mgmofs.qdrant_collection eoshome

Indexing
--------

Indexing is a space setting and applies only to the ``default`` space. It
takes effect without a restart:

.. code-block:: bash

   eos space config default space.qdrant.index=1
   eos space config default space.qdrant.index=scan
   eos space config default space.qdrant.index=0

Accepted values are ``1``, ``true``, ``scan``, ``0``, and ``false``. The
default is off. ``1`` and ``true`` queue a file on the entry server when its
write closes, and the disk scan queues anything that close did not. ``scan``
leaves the close path alone and indexes a file when the disk scan first sees
its checksum. Other spaces and other values are rejected.

``1`` and ``true`` queue the entry server on a successful write close. The
other replicas are not queued on close. The FST indexer re-reads the local
replica, extracts the text, and upserts the index without waiting for the
disk scan. ``scan`` waits for that scan. With the default ranker and the
Qdrant backend the FST
turns each chunk into a BM25 sparse vector. With OpenSearch it sends the
chunk text and does not build that vector. No embedding server is contacted.
PDF text is extracted in the FST process with Poppler (``poppler-cpp``).
When ``qdrant_docling`` is set, each FST sends the selected files to the
Docling Serve at that URL and indexes the Markdown it returns. On an FST node
the ``eos-docling`` package provides that process, one per host, shared by
every FST instance. The package does not enable the unit. Enable it with
``systemctl enable --now eos-docling``. The URL is used by the FST, so
``http://127.0.0.1:5001`` is the Docling process on the same host. Docling is asked for pages 1–32 of a PDF, with OCR for bitmap pages
and tables in fast mode. With no ``qdrant_docling_suffixes`` every PDF is
sent, and a docx is sent only when the built-in reader finds no text.
``*`` sends every indexed file. A comma-separated list sends only those
suffixes, and the built-in readers handle the rest. A file sent to Docling
is indexed only when Docling returns ``success`` or ``partial_success``.
A timeout, a connection failure, or any other error leaves the checksum
out of the catalog, so a later scan tries again. An empty Markdown result
is a completed conversion and is recorded as no text. An empty
``qdrant_docling`` leaves extraction on the built-in readers. Files already
recorded in the catalog are not sent.
PNG, JPEG, TIFF, GIF, BMP, and WebP images are recognized with Tesseract
(``eng`` traineddata) and indexed as text. The long edge is scaled to at most
2000 pixels before recognition. The scan still runs, by default every
four hours, and queues any document the close did not. Erasure-coded
files are not indexed. The file name must end in one of: ``pdf``, ``docx``,
``doc``, ``odt``, ``rtf``, ``pptx``, ``ppt``, ``odp``, ``md``, ``markdown``,
``txt``, ``text``, ``tex``, ``latex``, ``ltx``, ``html``, ``htm``, ``rst``,
``png``, ``jpg``, ``jpeg``, ``tif``, ``tiff``, ``gif``, ``bmp``, ``webp``.
The comparison is case-insensitive. A file with another name is still indexed
when the first 8 KB are plain text: no NUL byte and no control byte other
than tab, newline, or carriage return. The scan reads that sample only for a
file under the size cap. A file larger than ``qdrant_maxbytes`` is skipped.

Search
------

The console command takes a quoted query. ``--limit`` defaults to 8 and cannot
exceed 50.

.. code-block:: bash

   eos file search "quarterly report" --limit 8

The same command is available on the gRPC file interface. Authenticated HTTP
clients use the MGM HTTP port:

.. code-block:: bash

   curl -sS -X POST https://mgm.example.org:8443/v1/search \
     -H 'Content-Type: application/json' \
     -d '{"query":"quarterly report","limit":8}'

The response is ``{"results":[{"fileid","path","chunk","score","text"}]}``.
``text`` is the matching chunk and is returned only after the ACL check. A
missing collection is an empty result list. A query that is empty or longer
than 4096 characters is rejected.
