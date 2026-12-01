.. index::
   single: Document search
   pair: Configuration; Qdrant

.. highlight:: rst

.. _qdrant:

Document search
===============

EOS can index the text of replica documents into an external `Qdrant
<https://qdrant.tech>`_ service and search that index for a caller. The MGM
is the only search endpoint. By default each FST scores the text with BM25 and
Qdrant stores those sparse vectors. An embedding model is used only when the
ranker is set to ``embed``. The MGM asks Qdrant for the nearest chunks and
returns a hit only after the caller's identity is allowed to read the file.
Qdrant does not see the caller, the path, or the ACL.

An empty ``mgmofs.qdrant_endpoint`` leaves the feature off. Indexing runs only
when that endpoint is set and ``space.qdrant.index`` is enabled on the
``default`` space. Search stays available after indexing is switched off, as
long as the Qdrant endpoint is set. The embedding endpoint is required only
for ``qdrant_ranker embed``.

MGM configuration
-----------------

Add the endpoint to ``/etc/xrd.cf.mgm``. Changing these keys requires an MGM
restart. The API key is not written to the log and is not returned to clients.

.. code-block:: text

   mgmofs.qdrant_endpoint http://qdrant.example:6333
   mgmofs.qdrant_apikey <secret>
   mgmofs.qdrant_collection eos
   mgmofs.qdrant_ranker bm25
   mgmofs.qdrant_overfetch 5
   mgmofs.qdrant_maxbytes 32M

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

   ======================== ================================================================
   Key                      Meaning
   ======================== ================================================================
   ``qdrant_endpoint``      Qdrant REST endpoint. Required. A missing scheme becomes
                            ``http://``.
   ``qdrant_apikey``        Optional Qdrant ``api-key``. It is not sent to the embedder.
   ``qdrant_collection``    Collection name. Default ``eos``. Created on the first upsert.
   ``qdrant_ranker``        ``bm25`` (default) or ``embed``. BM25 is computed on each FST.
   ``embed_endpoint``       Embedding URL, used only when the ranker is ``embed``.
                            ``https://`` is kept. A missing scheme becomes ``http://``.
                            If the value does not contain ``embeddings``,
                            ``/v1/embeddings`` is appended.
   ``embed_model``          Model name sent to the embedder. Default ``text-embedding``.
   ``embed_token``          Bearer token sent only to the embedder. Optional. A value that
                            already starts with ``Bearer`` is sent unchanged.
   ``qdrant_overfetch``     Candidates requested per result slot. Default ``5``, at least 1.
   ``qdrant_maxbytes``      Largest file accepted for indexing. Default ``32M``.
   ======================== ================================================================

BM25 and embedding points use different Qdrant vector types. Switching
``qdrant_ranker``, or changing ``embed_model``, needs a new
``qdrant_collection``. The catalog records the file checksum only, so an
existing collection is not rebuilt.

Indexing
--------

Indexing is a space setting and applies only to the ``default`` space. It
takes effect without a restart:

.. code-block:: bash

   eos space config default space.qdrant.index=1
   eos space config default space.qdrant.index=0

Accepted values are ``1``, ``true``, ``0``, and ``false``. The default is off.
Other spaces and other values are rejected.

A successful write close on the entry server queues that file immediately.
The other replicas are not queued on close. The FST indexer re-reads the
local replica, extracts the text, and upserts Qdrant without waiting for
the disk scan. With the default ranker the FST
turns each chunk into a BM25 sparse vector. No embedding server is contacted.
PDF text is extracted in the FST process with Poppler (``poppler-cpp``).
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
