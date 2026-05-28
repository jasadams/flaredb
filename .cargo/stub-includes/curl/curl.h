/*
 * Licensed under the Apache License, Version 2.0.
 * SPDX-License-Identifier: Apache-2.0
 *
 * Stub curl/curl.h — satisfies the dead #include in rdkafka-sys 4.10.0.
 *
 * librdkafka's config.h uses #cmakedefine01 WITH_OAUTHBEARER_OIDC, which
 * always #defines the macro (to 0 or 1). The source guard is #ifdef (not
 * #if), so the #include <curl/curl.h> fires even when curl is disabled.
 *
 * The guarded code block is compiled but all paths are dead because
 * WITH_OAUTHBEARER_OIDC == 0 at runtime. This stub provides just enough
 * type definitions for the dead code to compile.
 *
 * Remove this file once rdkafka-sys ships a fix upstream.
 */
#ifndef CURL_CURL_H
#define CURL_CURL_H

typedef void CURL;
typedef int CURLcode;
#define CURLE_OK 0

#endif /* CURL_CURL_H */
