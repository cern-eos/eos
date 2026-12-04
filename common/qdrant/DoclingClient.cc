//------------------------------------------------------------------------------
//! @file DoclingClient.cc
//! @brief HTTP client for one local Docling Serve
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

#include "common/qdrant/DoclingClient.hh"
#include <algorithm>
#include <cctype>
#include <curl/curl.h>
#include <json/json.h>
#include <sstream>

EOSCOMMONNAMESPACE_BEGIN

namespace {

size_t
CurlWrite(char* ptr, size_t size, size_t nmemb, void* userdata)
{
  auto* out = static_cast<std::string*>(userdata);
  out->append(ptr, size * nmemb);
  return size * nmemb;
}

std::string
Trim(std::string text)
{
  auto notSpace = [](unsigned char c) { return std::isspace(c) == 0; };
  text.erase(text.begin(), std::find_if(text.begin(), text.end(), notSpace));
  text.erase(std::find_if(text.rbegin(), text.rend(), notSpace).base(), text.end());
  return text;
}

std::string
ConvertUrl(std::string endpoint)
{
  while (!endpoint.empty() && endpoint.back() == '/') {
    endpoint.pop_back();
  }

  if (endpoint.find("://") == std::string::npos) {
    endpoint.insert(0, "http://");
  }

  const std::string path = "/v1/convert/file";

  if (endpoint.size() >= path.size() &&
      endpoint.compare(endpoint.size() - path.size(), path.size(), path) == 0) {
    return endpoint;
  }

  return endpoint + path;
}

std::string
UploadName(std::string_view filename, std::string_view suffix)
{
  const auto slash = filename.find_last_of('/');
  std::string name(slash == std::string_view::npos ? filename
                                                   : filename.substr(slash + 1));

  if (name.empty()) {
    name = suffix.empty() ? "document.bin" : "document." + std::string(suffix);
  }

  for (char& c : name) {
    if (c == '"' || c == '\r' || c == '\n') {
      c = '_';
    }
  }

  return name;
}

std::string
DoclingFormat(std::string_view suffix)
{
  if (suffix == "pdf" || suffix == "docx" || suffix == "doc" || suffix == "pptx" ||
      suffix == "ppt" || suffix == "odt" || suffix == "odp" || suffix == "rtf") {
    return std::string(suffix);
  }

  if (suffix == "html" || suffix == "htm") {
    return "html";
  }

  if (suffix == "md" || suffix == "markdown") {
    return "md";
  }

  if (suffix == "tex" || suffix == "latex" || suffix == "ltx") {
    return "latex";
  }

  if (suffix == "png" || suffix == "jpg" || suffix == "jpeg" || suffix == "tif" ||
      suffix == "tiff" || suffix == "gif" || suffix == "bmp" || suffix == "webp") {
    return "image";
  }

  return {};
}

const char*
ContentType(std::string_view suffix)
{
  if (suffix == "pdf") {
    return "application/pdf";
  }

  if (suffix == "docx") {
    return "application/vnd.openxmlformats-officedocument.wordprocessingml.document";
  }

  if (suffix == "pptx") {
    return "application/vnd.openxmlformats-officedocument.presentationml.presentation";
  }

  if (suffix == "png") {
    return "image/png";
  }

  if (suffix == "jpg" || suffix == "jpeg") {
    return "image/jpeg";
  }

  if (suffix == "gif") {
    return "image/gif";
  }

  if (suffix == "tif" || suffix == "tiff") {
    return "image/tiff";
  }

  if (suffix == "bmp") {
    return "image/bmp";
  }

  if (suffix == "webp") {
    return "image/webp";
  }

  if (suffix == "html" || suffix == "htm") {
    return "text/html";
  }

  return "application/octet-stream";
}

void
AddField(curl_mime* mime, const char* name, const char* value)
{
  curl_mimepart* part = curl_mime_addpart(mime);
  curl_mime_name(part, name);
  curl_mime_data(part, value, CURL_ZERO_TERMINATED);
}

bool
PostDocling(const std::string& url, const std::string& name, std::string_view bytes,
            std::string_view suffix, bool limitPages, long& status, std::string& response,
            std::string& error)
{
  CURL* easy = curl_easy_init();

  if (easy == nullptr) {
    error = "failed to initialise HTTP client";
    return false;
  }

  curl_mime* mime = curl_mime_init(easy);

  if (mime == nullptr) {
    curl_easy_cleanup(easy);
    error = "failed to initialise HTTP client";
    return false;
  }

  curl_slist* headers = curl_slist_append(nullptr, "Accept: application/json");
  const std::string format = DoclingFormat(suffix);
  curl_mimepart* file = curl_mime_addpart(mime);
  curl_mime_name(file, "files");
  curl_mime_filename(file, name.c_str());
  curl_mime_type(file, ContentType(suffix));

  if (bytes.empty()) {
    curl_mime_data(file, "", 0);
  } else {
    curl_mime_data(file, bytes.data(), static_cast<curl_off_t>(bytes.size()));
  }

  if (!format.empty()) {
    AddField(mime, "from_formats", format.c_str());
  }

  AddField(mime, "to_formats", "md");
  AddField(mime, "do_ocr", "true");
  AddField(mime, "force_ocr", "false");
  AddField(mime, "table_mode", "fast");
  AddField(mime, "image_export_mode", "placeholder");
  AddField(mime, "ocr_lang", "en");
  AddField(mime, "abort_on_error", "false");
  AddField(mime, "document_timeout", "110");

  if (limitPages) {
    AddField(mime, "page_range", "1");
    AddField(mime, "page_range", "32");
  }

  response.clear();
  curl_easy_setopt(easy, CURLOPT_URL, url.c_str());
  curl_easy_setopt(easy, CURLOPT_MIMEPOST, mime);
  curl_easy_setopt(easy, CURLOPT_HTTPHEADER, headers);
  curl_easy_setopt(easy, CURLOPT_WRITEFUNCTION, CurlWrite);
  curl_easy_setopt(easy, CURLOPT_WRITEDATA, &response);
  curl_easy_setopt(easy, CURLOPT_TIMEOUT, 120L);
  curl_easy_setopt(easy, CURLOPT_NOSIGNAL, 1L);
  const CURLcode rc = curl_easy_perform(easy);
  status = 0;

  if (rc == CURLE_OK) {
    curl_easy_getinfo(easy, CURLINFO_RESPONSE_CODE, &status);
  }

  curl_slist_free_all(headers);
  curl_mime_free(mime);
  curl_easy_cleanup(easy);

  if (rc != CURLE_OK) {
    error = curl_easy_strerror(rc);
    return false;
  }

  return true;
}

} // namespace

bool
DoclingMarkdownFromResponse(std::string_view body, std::string& markdown,
                            std::string& error)
{
  markdown.clear();
  Json::Value root;
  Json::CharReaderBuilder builder;
  std::string parseError;
  std::istringstream in{std::string(body)};

  if (!Json::parseFromStream(builder, in, &root, &parseError)) {
    error = "docling returned invalid JSON";
    return false;
  }

  const std::string status = root.get("status", "").asString();

  if (status != "success" && status != "partial_success") {
    error = status.empty() ? "docling returned no status" : "docling status is " + status;
    return false;
  }

  markdown = Trim(root["document"].get("md_content", "").asString());
  return true;
}

bool
FetchDoclingMarkdown(const std::string& endpoint, std::string_view filename,
                     std::string_view bytes, std::string_view suffix,
                     std::string& markdown, std::string& error)
{
  markdown.clear();

  if (endpoint.empty()) {
    error = "docling endpoint is not configured";
    return false;
  }

  const std::string url = ConvertUrl(endpoint);
  const std::string name = UploadName(filename, suffix);
  const bool pdf = suffix == "pdf";
  long status = 0;
  std::string response;

  if (!PostDocling(url, name, bytes, suffix, pdf, status, response, error)) {
    return false;
  }

  // Some Docling releases reject the repeated page_range field. The whole
  // document still fits the caller's timeout, so try once without the range.
  if (status == 422 && pdf &&
      !PostDocling(url, name, bytes, suffix, false, status, response, error)) {
    return false;
  }

  if (status < 200 || status >= 300) {
    error = "docling returned HTTP " + std::to_string(status);
    return false;
  }

  return DoclingMarkdownFromResponse(response, markdown, error);
}

EOSCOMMONNAMESPACE_END
