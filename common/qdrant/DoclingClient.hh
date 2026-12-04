//------------------------------------------------------------------------------
//! @file DoclingClient.hh
//! @brief Ask a local Docling Serve for Markdown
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

#pragma once
#include "common/Namespace.hh"
#include <string>
#include <string_view>

EOSCOMMONNAMESPACE_BEGIN

//------------------------------------------------------------------------------
//! Markdown from a Docling `/v1/convert/file` JSON body. True when `status`
//! is `success` or `partial_success`. `markdown` is empty when Docling
//! processed the file and found no text.
//------------------------------------------------------------------------------
bool DoclingMarkdownFromResponse(std::string_view body, std::string& markdown,
                                 std::string& error);

//------------------------------------------------------------------------------
//! POST one file to `endpoint` + `/v1/convert/file`. A pdf asks Docling for
//! pages 1–32. `suffix` selects the input format. False means Docling did
//! not process the file.
//------------------------------------------------------------------------------
bool FetchDoclingMarkdown(const std::string& endpoint, std::string_view filename,
                          std::string_view bytes, std::string_view suffix,
                          std::string& markdown, std::string& error);

EOSCOMMONNAMESPACE_END
