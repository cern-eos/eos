//------------------------------------------------------------------------------
//! @file QdrantClient.cc
//! @brief HTTP client for one external Qdrant collection and its embedder
//------------------------------------------------------------------------------

/************************************************************************
 * EOS - the CERN Disk Storage System                                   *
 * Copyright (C) 2026 CERN/Switzerland                                  *
 *                                                                      *
 * This program is free software: you can redistribute it and/or modify *
 * it under the terms of the GNU General Public License as published by *
 * the Free Software Foundation, either version 3 of the License, or    *
 * (at your option) any later version.                                  *
 *                                                                      *
 * This program is distributed in the hope that it will be useful,      *
 * but WITHOUT ANY WARRANTY; without even the implied warranty of       *
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the        *
 * GNU General Public License for more details.                         *
 *                                                                      *
 * You should have received a copy of the GNU General Public License    *
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.*
 ************************************************************************/

#include "common/qdrant/QdrantClient.hh"
#include "common/qdrant/DocumentIndex.hh"
#include <cctype>
#include <cstdio>
#include <curl/curl.h>
#include <json/json.h>
#include <sstream>

EOSCOMMONNAMESPACE_BEGIN

namespace {

struct CurlSession {
  CURL* easy = nullptr;
  curl_slist* headers = nullptr;
  std::string body;

  CurlSession()
      : easy(curl_easy_init())
  {
  }
  ~CurlSession()
  {
    curl_slist_free_all(headers);
    curl_easy_cleanup(easy);
  }

  CurlSession(const CurlSession&) = delete;
  CurlSession& operator=(const CurlSession&) = delete;
};

size_t
CurlWrite(char* ptr, size_t size, size_t nmemb, void* userdata)
{
  auto* out = static_cast<std::string*>(userdata);
  out->append(ptr, size * nmemb);
  return size * nmemb;
}

std::string
JsonString(const Json::Value& value)
{
  Json::StreamWriterBuilder builder;
  builder["indentation"] = "";
  return Json::writeString(builder, value);
}

bool
BearerPrefix(const std::string& value)
{
  const std::string prefix = "bearer ";

  if (value.size() < prefix.size()) {
    return false;
  }

  for (size_t i = 0; i < prefix.size(); ++i) {
    if (std::tolower(static_cast<unsigned char>(value[i])) != prefix[i]) {
      return false;
    }
  }

  return true;
}

std::string
Base64(const std::string& value)
{
  static constexpr char kAlphabet[] =
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  std::string out;
  out.reserve(((value.size() + 2) / 3) * 4);
  unsigned buffer = 0;
  int bits = 0;

  for (unsigned char byte : value) {
    buffer = (buffer << 8) | byte;
    bits += 8;

    while (bits >= 6) {
      bits -= 6;
      out.push_back(kAlphabet[(buffer >> bits) & 0x3f]);
    }
  }

  if (bits > 0) {
    const unsigned mask = (1u << bits) - 1u;
    out.push_back(kAlphabet[(buffer & mask) << (6 - bits)]);
  }

  while (out.size() % 4 != 0) {
    out.push_back('=');
  }

  return out;
}

bool
StartsWithIgnoreCase(const std::string& value, const char* prefix)
{
  const size_t length = std::char_traits<char>::length(prefix);

  if (value.size() < length) {
    return false;
  }

  for (size_t i = 0; i < length; ++i) {
    if (std::tolower(static_cast<unsigned char>(value[i])) !=
        std::tolower(static_cast<unsigned char>(prefix[i]))) {
      return false;
    }
  }

  return true;
}

std::string
OpenSearchAuthorization(const std::string& apiKey)
{
  if (apiKey.empty() || StartsWithIgnoreCase(apiKey, "basic ") ||
      StartsWithIgnoreCase(apiKey, "bearer ") ||
      StartsWithIgnoreCase(apiKey, "apikey ")) {
    return apiKey;
  }

  if (apiKey.find(':') != std::string::npos) {
    return "Basic " + Base64(apiKey);
  }

  return "ApiKey " + apiKey;
}

bool
HttpCall(const std::string& method, const std::string& url, const std::string& apiKey,
         const std::string& request, long timeoutSec, long& status, std::string& response,
         std::string& error, const std::string& authorization = {},
         const std::string& contentType = "application/json",
         bool apiKeyIsAuthorization = false)
{
  const std::string openSearchAuth =
      apiKeyIsAuthorization ? OpenSearchAuthorization(apiKey) : std::string();
  const std::string& effectiveAuth =
      apiKeyIsAuthorization ? openSearchAuth : authorization;
  CurlSession curl;

  if (curl.easy == nullptr) {
    error = "failed to initialise HTTP client";
    return false;
  }

  const std::string typeHeader = "Content-Type: " + contentType;
  curl.headers = curl_slist_append(curl.headers, typeHeader.c_str());
  curl.headers = curl_slist_append(curl.headers, "Accept: application/json");
  std::string keyHeader;
  std::string authHeader;

  if (!apiKey.empty() && !apiKeyIsAuthorization) {
    keyHeader = "api-key: " + apiKey;
    curl.headers = curl_slist_append(curl.headers, keyHeader.c_str());
  }

  if (!effectiveAuth.empty()) {
    if (apiKeyIsAuthorization) {
      authHeader = "Authorization: " + effectiveAuth;
    } else {
      authHeader = BearerPrefix(effectiveAuth) ? "Authorization: " + effectiveAuth
                                               : "Authorization: Bearer " + effectiveAuth;
    }

    curl.headers = curl_slist_append(curl.headers, authHeader.c_str());
  }

  curl_easy_setopt(curl.easy, CURLOPT_URL, url.c_str());
  curl_easy_setopt(curl.easy, CURLOPT_CUSTOMREQUEST, method.c_str());
  curl_easy_setopt(curl.easy, CURLOPT_HTTPHEADER, curl.headers);
  curl_easy_setopt(curl.easy, CURLOPT_POSTFIELDS, request.c_str());
  curl_easy_setopt(curl.easy, CURLOPT_POSTFIELDSIZE, static_cast<long>(request.size()));
  curl_easy_setopt(curl.easy, CURLOPT_WRITEFUNCTION, CurlWrite);
  curl_easy_setopt(curl.easy, CURLOPT_WRITEDATA, &curl.body);
  curl_easy_setopt(curl.easy, CURLOPT_TIMEOUT, timeoutSec);
  curl_easy_setopt(curl.easy, CURLOPT_NOSIGNAL, 1L);
  curl_easy_setopt(curl.easy, CURLOPT_FOLLOWLOCATION, 1L);

  const CURLcode rc = curl_easy_perform(curl.easy);

  if (rc != CURLE_OK) {
    error = curl_easy_strerror(rc);
    return false;
  }

  curl_easy_getinfo(curl.easy, CURLINFO_RESPONSE_CODE, &status);
  response = std::move(curl.body);
  return true;
}

std::string
JoinUrl(const std::string& endpoint, const std::string& path)
{
  if (!endpoint.empty() && endpoint.back() == '/') {
    return endpoint.substr(0, endpoint.size() - 1) + path;
  }

  return endpoint + path;
}

std::string
PointId(uint64_t fid, uint32_t chunk)
{
  char buf[40];
  snprintf(buf, sizeof(buf), "%08x-%04x-%04x-%04x-%012x",
           static_cast<unsigned>((fid >> 32) & 0xffffffffu),
           static_cast<unsigned>((fid >> 16) & 0xffffu),
           static_cast<unsigned>(fid & 0xffffu),
           static_cast<unsigned>((chunk >> 16) & 0xffffu),
           static_cast<unsigned>(chunk & 0xffffffffu));
  return buf;
}

std::vector<float>
ParseEmbedding(const std::string& body, std::string& error)
{
  Json::Value root;
  Json::CharReaderBuilder builder;
  std::string parseError;
  std::istringstream in(body);

  if (!Json::parseFromStream(builder, in, &root, &parseError)) {
    error = "embedder returned invalid JSON";
    return {};
  }

  const Json::Value* vector = nullptr;

  if (root.isMember("data") && root["data"].isArray() && !root["data"].empty() &&
      root["data"][0].isMember("embedding")) {
    vector = &root["data"][0]["embedding"];
  } else if (root.isMember("embedding")) {
    vector = &root["embedding"];
  } else if (root.isMember("vector")) {
    vector = &root["vector"];
  }

  if (vector == nullptr || !vector->isArray() || vector->empty()) {
    error = "embedder response has no vector";
    return {};
  }

  std::vector<float> values;
  values.reserve(vector->size());

  for (const auto& entry : *vector) {
    if (!entry.isNumeric()) {
      error = "embedder vector is not numeric";
      return {};
    }

    values.push_back(entry.asFloat());
  }

  return values;
}

} // namespace

void
QdrantClient::Update(Settings settings)
{
  if (settings.collection.empty()) {
    settings.collection = "eos";
  }

  if (settings.embedModel.empty()) {
    settings.embedModel = "text-embedding";
  }

  const std::lock_guard<std::mutex> lock(mMutex);

  if (settings.endpoint != mSettings.endpoint ||
      settings.collection != mSettings.collection ||
      settings.embedModel != mSettings.embedModel ||
      settings.backend != mSettings.backend) {
    mReady = false;
    mSparseReady = false;
    mOpenSearchReady = false;
    mDim = 0;
    mOpenSearchDim = 0;
  }

  mSettings = std::move(settings);
}

QdrantClient::Settings
QdrantClient::CopySettings()
{
  const std::lock_guard<std::mutex> lock(mMutex);
  return mSettings;
}

bool
QdrantClient::EnsureCollection(const Settings& settings, const std::vector<float>& probe,
                               std::string& error)
{
  const std::lock_guard<std::mutex> lock(mMutex);

  if (mReady && mDim == static_cast<int>(probe.size())) {
    return true;
  }

  if (mReady && mDim != static_cast<int>(probe.size())) {
    error = "embedding dimension does not match the Qdrant collection";
    return false;
  }

  Json::Value vectors;
  vectors["size"] = static_cast<int>(probe.size());
  vectors["distance"] = "Cosine";
  Json::Value body;
  body["vectors"] = vectors;
  long status = 0;
  std::string response;
  const std::string url =
      JoinUrl(settings.endpoint, "/collections/" + settings.collection);

  if (!HttpCall("PUT", url, settings.apiKey, JsonString(body), 30, status, response,
                error)) {
    return false;
  }

  if (status != 200 && status != 201 && status != 409) {
    error = "failed to create Qdrant collection: HTTP " + std::to_string(status);
    return false;
  }

  Json::Value index;
  index["field_name"] = "fileid";
  index["field_schema"] = "keyword";
  std::string indexError;
  HttpCall("PUT", url + "/index", settings.apiKey, JsonString(index), 30, status,
           response, indexError);
  mReady = true;
  mDim = static_cast<int>(probe.size());
  return true;
}

std::vector<float>
QdrantClient::Embed(const std::string& text, std::string& error)
{
  const Settings settings = CopySettings();
  Json::Value body;
  body["model"] = settings.embedModel;
  body["input"] = text;
  long status = 0;
  std::string response;

  // The Qdrant api-key stays on Qdrant. The embedder gets its own bearer token.
  if (!HttpCall("POST", settings.embedEndpoint, "", JsonString(body), 60, status,
                response, error, settings.embedToken)) {
    return {};
  }

  if (status < 200 || status >= 300) {
    error = "embedder returned HTTP " + std::to_string(status);
    return {};
  }

  return ParseEmbedding(response, error);
}

bool
QdrantClient::DeleteFile(uint64_t fid, std::string& error)
{
  const Settings settings = CopySettings();

  if (IsOpenSearchBackend(settings.backend)) {
    return OpenSearchDelete(fid, error);
  }

  Json::Value match;
  match["value"] = std::to_string(fid);
  Json::Value clause;
  clause["key"] = "fileid";
  clause["match"] = match;
  Json::Value must(Json::arrayValue);
  must.append(clause);
  Json::Value filter;
  filter["must"] = must;
  Json::Value body;
  body["filter"] = filter;
  long status = 0;
  std::string response;
  const std::string url =
      JoinUrl(settings.endpoint,
              "/collections/" + settings.collection + "/points/delete?wait=true");

  if (!HttpCall("POST", url, settings.apiKey, JsonString(body), 60, status, response,
                error)) {
    return false;
  }

  if (status == 200 || status == 404) {
    return true;
  }

  error = "Qdrant delete returned HTTP " + std::to_string(status);
  return false;
}

bool
QdrantClient::Upsert(uint64_t fid, const std::string& checksum,
                     const std::vector<std::string>& chunks,
                     const std::vector<std::vector<float>>& vectors, std::string& error)
{
  if (chunks.empty() || chunks.size() != vectors.size()) {
    error = "chunk and vector counts differ";
    return false;
  }

  const Settings settings = CopySettings();

  if (IsOpenSearchBackend(settings.backend)) {
    return OpenSearchUpsert(fid, checksum, chunks, &vectors, settings.embedModel, error);
  }

  if (!EnsureCollection(settings, vectors.front(), error)) {
    return false;
  }

  Json::Value points(Json::arrayValue);

  for (size_t i = 0; i < chunks.size(); ++i) {
    Json::Value payload;
    payload["fileid"] = std::to_string(fid);
    payload["chunk"] = static_cast<Json::UInt>(i);
    payload["checksum"] = checksum;
    payload["model"] = settings.embedModel;
    payload["text"] = chunks[i];
    Json::Value vector(Json::arrayValue);

    for (float value : vectors[i]) {
      vector.append(value);
    }

    Json::Value point;
    point["id"] = PointId(fid, static_cast<uint32_t>(i));
    point["vector"] = vector;
    point["payload"] = payload;
    points.append(point);
  }

  Json::Value body;
  body["points"] = points;
  long status = 0;
  std::string response;
  const std::string url = JoinUrl(
      settings.endpoint, "/collections/" + settings.collection + "/points?wait=true");

  if (!HttpCall("PUT", url, settings.apiKey, JsonString(body), 120, status, response,
                error)) {
    return false;
  }

  if (status < 200 || status >= 300) {
    error = "Qdrant upsert returned HTTP " + std::to_string(status);
    return false;
  }

  return true;
}

bool
QdrantClient::Search(const std::vector<float>& vector, int limit, long& status,
                     std::string& body, std::string& error)
{
  const Settings settings = CopySettings();

  if (IsOpenSearchBackend(settings.backend)) {
    return OpenSearchSearch({}, &vector, limit, status, body, error);
  }

  Json::Value requestVector(Json::arrayValue);

  for (float value : vector) {
    requestVector.append(value);
  }

  Json::Value request;
  request["query"] = requestVector;
  request["limit"] = limit;
  request["with_payload"] = true;
  const std::string url =
      JoinUrl(settings.endpoint, "/collections/" + settings.collection + "/points/query");
  return HttpCall("POST", url, settings.apiKey, JsonString(request), 30, status, body,
                  error);
}

bool
QdrantClient::EnsureSparseCollection(const Settings& settings, std::string& error)
{
  const std::lock_guard<std::mutex> lock(mMutex);

  if (mSparseReady) {
    return true;
  }

  Json::Value text;
  text["modifier"] = "idf";
  Json::Value sparse;
  sparse[kQdrantSparseVector] = text;
  Json::Value body;
  body["sparse_vectors"] = sparse;
  long status = 0;
  std::string response;
  const std::string url =
      JoinUrl(settings.endpoint, "/collections/" + settings.collection);

  if (!HttpCall("PUT", url, settings.apiKey, JsonString(body), 30, status, response,
                error)) {
    return false;
  }

  if (status != 200 && status != 201 && status != 409) {
    error = "failed to create Qdrant collection: HTTP " + std::to_string(status);
    return false;
  }

  Json::Value index;
  index["field_name"] = "fileid";
  index["field_schema"] = "keyword";
  std::string indexError;
  HttpCall("PUT", url + "/index", settings.apiKey, JsonString(index), 30, status,
           response, indexError);
  mSparseReady = true;
  return true;
}

bool
QdrantClient::UpsertSparse(uint64_t fid, const std::string& checksum,
                           const std::vector<std::string>& chunks,
                           const std::vector<SparseVector>& vectors, std::string& error)
{
  {
    const Settings settings = CopySettings();

    if (IsOpenSearchBackend(settings.backend)) {
      return OpenSearchUpsert(fid, checksum, chunks, nullptr, kQdrantBm25Ranker, error);
    }
  }

  if (chunks.empty() || chunks.size() != vectors.size()) {
    error = "chunk and vector counts differ";
    return false;
  }

  Json::Value points(Json::arrayValue);

  for (size_t i = 0; i < chunks.size(); ++i) {
    if (vectors[i].indices.empty() ||
        vectors[i].indices.size() != vectors[i].values.size()) {
      continue;
    }

    Json::Value indices(Json::arrayValue);
    Json::Value values(Json::arrayValue);

    for (size_t term = 0; term < vectors[i].indices.size(); ++term) {
      indices.append(static_cast<Json::UInt>(vectors[i].indices[term]));
      values.append(vectors[i].values[term]);
    }

    Json::Value sparse;
    sparse["indices"] = indices;
    sparse["values"] = values;
    Json::Value named;
    named[kQdrantSparseVector] = sparse;
    Json::Value payload;
    payload["fileid"] = std::to_string(fid);
    payload["chunk"] = static_cast<Json::UInt>(i);
    payload["checksum"] = checksum;
    payload["model"] = kQdrantBm25Ranker;
    payload["text"] = chunks[i];
    Json::Value point;
    point["id"] = PointId(fid, static_cast<uint32_t>(i));
    point["vector"] = named;
    point["payload"] = payload;
    points.append(point);
  }

  if (points.empty()) {
    return true;
  }

  const Settings settings = CopySettings();

  if (!EnsureSparseCollection(settings, error)) {
    return false;
  }

  Json::Value body;
  body["points"] = points;
  long status = 0;
  std::string response;
  const std::string url = JoinUrl(
      settings.endpoint, "/collections/" + settings.collection + "/points?wait=true");

  if (!HttpCall("PUT", url, settings.apiKey, JsonString(body), 120, status, response,
                error)) {
    return false;
  }

  if (status < 200 || status >= 300) {
    error = "Qdrant upsert returned HTTP " + std::to_string(status);
    return false;
  }

  return true;
}

bool
QdrantClient::SearchSparse(const SparseVector& vector, int limit, long& status,
                           std::string& body, std::string& error,
                           const std::string& query)
{
  {
    const Settings settings = CopySettings();

    if (IsOpenSearchBackend(settings.backend)) {
      return OpenSearchSearch(query, nullptr, limit, status, body, error);
    }
  }

  if (vector.indices.empty() || vector.indices.size() != vector.values.size()) {
    error = "query has no indexable terms";
    return false;
  }

  const Settings settings = CopySettings();
  Json::Value indices(Json::arrayValue);
  Json::Value values(Json::arrayValue);

  for (size_t term = 0; term < vector.indices.size(); ++term) {
    indices.append(static_cast<Json::UInt>(vector.indices[term]));
    values.append(vector.values[term]);
  }

  Json::Value sparse;
  sparse["indices"] = indices;
  sparse["values"] = values;
  Json::Value request;
  request["query"] = sparse;
  request["using"] = kQdrantSparseVector;
  request["limit"] = limit;
  request["with_payload"] = true;
  // Qdrant 1.19 removed POST /points/search. /points/query is the sparse path.
  const std::string url =
      JoinUrl(settings.endpoint, "/collections/" + settings.collection + "/points/query");
  return HttpCall("POST", url, settings.apiKey, JsonString(request), 30, status, body,
                  error);
}

namespace {

std::string
OpenSearchIndexName(std::string name)
{
  for (char& c : name) {
    c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  }

  return name.empty() ? std::string("eos") : name;
}

Json::Value
OpenSearchProperties(int dimension)
{
  Json::Value properties;
  properties["fileid"]["type"] = "keyword";
  properties["chunk"]["type"] = "integer";
  properties["checksum"]["type"] = "keyword";
  properties["model"]["type"] = "keyword";
  properties["text"]["type"] = "text";

  if (dimension > 0) {
    Json::Value vector;
    vector["type"] = "knn_vector";
    vector["dimension"] = dimension;
    vector["method"]["name"] = "hnsw";
    vector["method"]["space_type"] = "cosinesimil";
    vector["method"]["engine"] = "lucene";
    properties["vector"] = vector;
  }

  return properties;
}

bool
OpenSearchCall(const std::string& method, const std::string& url,
               const QdrantClient::Settings& settings, const std::string& request,
               long timeoutSec, long& status, std::string& response, std::string& error,
               const std::string& contentType = "application/json")
{
  return HttpCall(method, url, settings.apiKey, request, timeoutSec, status, response,
                  error, {}, contentType, true);
}

int
OpenSearchVectorDimension(const std::string& body)
{
  Json::Value root;
  Json::CharReaderBuilder builder;
  std::string parseError;
  std::istringstream in(body);

  if (!Json::parseFromStream(builder, in, &root, &parseError) || !root.isObject()) {
    return 0;
  }

  for (const auto& name : root.getMemberNames()) {
    const Json::Value& properties = root[name]["mappings"]["properties"];

    if (properties.isMember("vector") && properties["vector"].isMember("dimension")) {
      return properties["vector"]["dimension"].asInt();
    }
  }

  return 0;
}

std::string
QdrantShapedHits(const std::string& body, std::string& error)
{
  Json::Value root;
  Json::CharReaderBuilder builder;
  std::string parseError;
  std::istringstream in(body);

  if (!Json::parseFromStream(builder, in, &root, &parseError)) {
    error = "OpenSearch returned invalid JSON";
    return {};
  }

  Json::Value result(Json::arrayValue);
  const Json::Value& hits = root["hits"]["hits"];

  if (hits.isArray()) {
    for (const Json::Value& hit : hits) {
      Json::Value item;
      item["score"] = hit.isMember("_score") ? hit["_score"] : Json::Value(0);
      item["payload"] = hit["_source"];
      result.append(item);
    }
  }

  Json::Value shaped;
  shaped["result"] = result;
  return JsonString(shaped);
}

} // namespace

bool
QdrantClient::EnsureOpenSearch(const Settings& settings, int dimension,
                               std::string& error)
{
  const std::lock_guard<std::mutex> lock(mMutex);

  if (mOpenSearchReady && (dimension <= 0 || mOpenSearchDim == dimension)) {
    return true;
  }

  if (mOpenSearchReady && mOpenSearchDim > 0 && dimension > 0 &&
      mOpenSearchDim != dimension) {
    error = "embedding dimension does not match the OpenSearch index";
    return false;
  }

  const std::string index = OpenSearchIndexName(settings.collection);
  const std::string url = JoinUrl(settings.endpoint, "/" + index);
  long status = 0;
  std::string response;

  if (!OpenSearchCall("GET", url, settings, {}, 30, status, response, error)) {
    return false;
  }

  const bool exists = status >= 200 && status < 300;
  int existingDim = exists ? OpenSearchVectorDimension(response) : 0;

  if (!exists && status != 404) {
    error = "failed to read OpenSearch index: HTTP " + std::to_string(status);
    return false;
  }

  if (exists && existingDim > 0 && dimension > 0 && existingDim != dimension) {
    error = "embedding dimension does not match the OpenSearch index";
    return false;
  }

  bool createdWithVector = false;

  if (!exists) {
    Json::Value body;
    body["settings"]["index"]["knn"] = true;
    body["mappings"]["properties"] = OpenSearchProperties(dimension);

    if (!OpenSearchCall("PUT", url, settings, JsonString(body), 30, status, response,
                        error)) {
      return false;
    }

    const bool already =
        status == 400 &&
        response.find("resource_already_exists_exception") != std::string::npos;

    if (already) {
      if (!OpenSearchCall("GET", url, settings, {}, 30, status, response, error)) {
        return false;
      }

      if (status < 200 || status >= 300) {
        error = "failed to read OpenSearch index: HTTP " + std::to_string(status);
        return false;
      }

      existingDim = OpenSearchVectorDimension(response);
    } else if (status < 200 || status >= 300) {
      error = "failed to create OpenSearch index: HTTP " + std::to_string(status);
      return false;
    } else {
      createdWithVector = dimension > 0;
    }
  }

  if (dimension > 0 && existingDim > 0 && existingDim != dimension) {
    error = "embedding dimension does not match the OpenSearch index";
    return false;
  }

  if (dimension > 0 && existingDim == 0 && !createdWithVector) {
    Json::Value body;
    body["properties"]["vector"] = OpenSearchProperties(dimension)["vector"];

    if (!OpenSearchCall("PUT", url + "/_mapping", settings, JsonString(body), 30, status,
                        response, error)) {
      return false;
    }

    if (status < 200 || status >= 300) {
      error = "failed to add OpenSearch vector field: HTTP " + std::to_string(status);
      return false;
    }
  }

  mOpenSearchReady = true;

  if (dimension > 0) {
    mOpenSearchDim = dimension;
  } else if (existingDim > 0) {
    mOpenSearchDim = existingDim;
  }

  return true;
}

bool
QdrantClient::OpenSearchDelete(uint64_t fid, std::string& error)
{
  const Settings settings = CopySettings();
  const std::string index = OpenSearchIndexName(settings.collection);
  Json::Value body;
  body["query"]["term"]["fileid"] = std::to_string(fid);
  long status = 0;
  std::string response;
  const std::string url =
      JoinUrl(settings.endpoint,
              "/" + index + "/_delete_by_query?conflicts=proceed&refresh=true");

  if (!OpenSearchCall("POST", url, settings, JsonString(body), 60, status, response,
                      error)) {
    return false;
  }

  if (status == 404) {
    return true;
  }

  if (status < 200 || status >= 300) {
    error = "OpenSearch delete returned HTTP " + std::to_string(status);
    return false;
  }

  Json::Value root;
  Json::CharReaderBuilder builder;
  std::string parseError;
  std::istringstream in(response);

  if (!Json::parseFromStream(builder, in, &root, &parseError)) {
    error = "OpenSearch returned invalid JSON";
    return false;
  }

  if (root.get("timed_out", false).asBool() ||
      (root["failures"].isArray() && !root["failures"].empty())) {
    error = "OpenSearch delete did not finish";
    return false;
  }

  return true;
}

bool
QdrantClient::OpenSearchUpsert(uint64_t fid, const std::string& checksum,
                               const std::vector<std::string>& chunks,
                               const std::vector<std::vector<float>>* vectors,
                               const std::string& model, std::string& error)
{
  if (vectors != nullptr && chunks.size() != vectors->size()) {
    error = "chunk and vector counts differ";
    return false;
  }

  const Settings settings = CopySettings();
  const int dimension = vectors == nullptr || vectors->empty()
                            ? 0
                            : static_cast<int>(vectors->front().size());

  if (!EnsureOpenSearch(settings, dimension, error)) {
    return false;
  }

  std::string bulk;

  for (size_t i = 0; i < chunks.size(); ++i) {
    if (chunks[i].empty()) {
      continue;
    }

    if (vectors != nullptr && (*vectors)[i].empty()) {
      error = "embedding is empty";
      return false;
    }

    Json::Value action;
    action["index"]["_id"] = PointId(fid, static_cast<uint32_t>(i));
    Json::Value doc;
    doc["fileid"] = std::to_string(fid);
    doc["chunk"] = static_cast<Json::UInt>(i);
    doc["checksum"] = checksum;
    doc["model"] = model;
    doc["text"] = chunks[i];

    if (vectors != nullptr) {
      Json::Value vector(Json::arrayValue);

      for (float value : (*vectors)[i]) {
        vector.append(value);
      }

      doc["vector"] = vector;
    }

    bulk += JsonString(action);
    bulk += '\n';
    bulk += JsonString(doc);
    bulk += '\n';
  }

  if (bulk.empty()) {
    return true;
  }

  const std::string index = OpenSearchIndexName(settings.collection);
  long status = 0;
  std::string response;
  const std::string url = JoinUrl(settings.endpoint, "/" + index + "/_bulk?refresh=true");

  if (!OpenSearchCall("POST", url, settings, bulk, 120, status, response, error,
                      "application/x-ndjson")) {
    return false;
  }

  if (status < 200 || status >= 300) {
    error = "OpenSearch upsert returned HTTP " + std::to_string(status);
    return false;
  }

  Json::Value root;
  Json::CharReaderBuilder builder;
  std::string parseError;
  std::istringstream in(response);

  if (!Json::parseFromStream(builder, in, &root, &parseError)) {
    error = "OpenSearch returned invalid JSON";
    return false;
  }

  if (root.isMember("errors") && root["errors"].asBool() && root["items"].isArray()) {
    for (const Json::Value& item : root["items"]) {
      const Json::Value& indexItem = item["index"];

      if (indexItem.isMember("error")) {
        error = "OpenSearch upsert failed: " + indexItem["error"]["reason"].asString();
        return false;
      }
    }

    error = "OpenSearch upsert failed";
    return false;
  }

  return true;
}

bool
QdrantClient::OpenSearchSearch(const std::string& query, const std::vector<float>* vector,
                               int limit, long& status, std::string& body,
                               std::string& error)
{
  if (vector == nullptr && query.empty()) {
    error = "opensearch query is empty";
    return false;
  }

  if (vector != nullptr && vector->empty()) {
    error = "embedding is empty";
    return false;
  }

  const Settings settings = CopySettings();
  Json::Value request;
  Json::Value source(Json::arrayValue);
  source.append("fileid");
  source.append("chunk");
  source.append("checksum");
  source.append("text");
  request["size"] = limit;
  request["_source"] = source;

  if (vector == nullptr) {
    request["query"]["match"]["text"] = query;
  } else {
    Json::Value values(Json::arrayValue);

    for (float value : *vector) {
      values.append(value);
    }

    request["query"]["knn"]["vector"]["vector"] = values;
    request["query"]["knn"]["vector"]["k"] = limit;
  }

  const std::string index = OpenSearchIndexName(settings.collection);
  const std::string url = JoinUrl(settings.endpoint, "/" + index + "/_search");
  std::string response;

  if (!OpenSearchCall("POST", url, settings, JsonString(request), 30, status, response,
                      error)) {
    return false;
  }

  if (status == 404) {
    body.clear();
    return true;
  }

  if (status < 200 || status >= 300) {
    error = "OpenSearch returned HTTP " + std::to_string(status);
    return false;
  }

  body = QdrantShapedHits(response, error);
  return error.empty();
}

EOSCOMMONNAMESPACE_END
