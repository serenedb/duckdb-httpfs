#include "catch.hpp"

#include "http/http_test_helper.hpp"
#include "http/httpfs.hpp"

namespace duckdb {

TEST_CASE("HTTP cache policy preserves repeated response headers", "[httpfs][cache]") {
	for (const auto &client : {"curl"}) {
		INFO(client);
		MockS3ServerConfig config;
		config.metadata.response_headers = {{"Cache-Control", "max-age=3600"}, {"Cache-Control", "no-cache"}};
		MockS3Server server(std::move(config));
		DuckDB db(nullptr);
		Connection con(db);
		HTTPTestHelper::Configure(db, con, 0, client);
		HTTPTestHelper::RequireQueryOk(con, "BEGIN TRANSACTION");
		auto &fs = FileSystem::GetFileSystem(*con.context);
		auto handle = fs.OpenFile(server.HTTPPath(), FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_DIRECT_IO);
		auto deadline = handle->Cast<HTTPFileHandle>().GetCacheValidUntil();
		REQUIRE(deadline);
		REQUIRE(*deadline == timestamp_t::ninfinity());
		REQUIRE_FALSE(handle->Cast<HTTPFileHandle>().CanReuseCachedData());
		handle.reset();
		handle = fs.OpenFile(server.HTTPPath(), FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_DIRECT_IO);
		REQUIRE(HTTPTestHelper::CountRequests(server.Observations(), "HEAD", 200) == 2);
		handle.reset();
		HTTPTestHelper::RequireQueryOk(con, "ROLLBACK");
	}
}

TEST_CASE("HTTP metadata cache lifetime is controlled by its setting", "[httpfs][cache]") {
	HTTPMetadataCacheEntry entry;
	entry.length = 42;
	entry.cache_valid_until = timestamp_t::ninfinity();
	for (const auto mode : {HTTPMetadataCacheMode::QUERY_LOCAL, HTTPMetadataCacheMode::GLOBAL}) {
		HTTPMetadataCache cache(mode);
		cache.Insert("expired", entry);
		HTTPMetadataCacheEntry result;
		const auto &lookup = cache;
		REQUIRE(lookup.Find("expired", result) == (mode == HTTPMetadataCacheMode::GLOBAL));
		entry.cache_valid_until = timestamp_t::infinity();
		cache.Insert("fresh", entry);
		REQUIRE(lookup.Find("fresh", result));
		REQUIRE(result.length == 42);
		entry.cache_valid_until = timestamp_t::ninfinity();
	}
}

TEST_CASE("Explicit cache settings preserve legacy reuse", "[httpfs][cache]") {
	MockS3ServerConfig config;
	config.metadata.response_headers = {{"Cache-Control", "no-store, max-age=0"}, {"Vary", "Origin"}};
	MockS3Server server(std::move(config));
	DuckDB db(nullptr);
	Connection con(db);
	HTTPTestHelper::Configure(db, con, 0);
	HTTPTestHelper::RequireQueryOk(con, "SET enable_http_metadata_cache=true");
	HTTPTestHelper::RequireQueryOk(con, "SET enable_external_file_cache=true");

	for (idx_t i = 0; i < 2; i++) {
		auto result = con.Query("SELECT content FROM read_blob('" + server.HTTPPath() + "')");
		REQUIRE_FALSE(result->HasError());
		REQUIRE(result->Collection().GetValue(0, 0).GetValue<string>() == server.ObjectData());
	}
	auto observations = server.Observations();
	REQUIRE(HTTPTestHelper::CountRequests(observations, "HEAD", 200) == 1);
	REQUIRE(HTTPTestHelper::CountRangeRequests(observations, 206) == 1);
}

TEST_CASE("HTTP cache validation follows file options and session settings", "[httpfs][cache]") {
	MockS3ServerConfig config;
	config.metadata.response_headers = {{"Cache-Control", "no-store, max-age=0"}, {"Vary", "*"}};
	MockS3Server server(std::move(config));
	DuckDB db(nullptr);
	Connection con(db);
	HTTPTestHelper::Configure(db, con, 0);
	HTTPTestHelper::RequireQueryOk(con, "BEGIN TRANSACTION");
	auto &fs = FileSystem::GetFileSystem(*con.context);
	OpenFileInfo file(server.HTTPPath());
	file.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	bool can_reuse = true;
	bool invalid_option = false;
	SECTION("per-file validation is disabled") {
		file.extended_info->options["validate_external_file_cache"] = Value::BOOLEAN(false);
	}
	SECTION("session validation is disabled") {
		HTTPTestHelper::RequireQueryOk(con, "SET validate_external_file_cache='NO_VALIDATION'");
	}
	SECTION("per-file validation overrides the session") {
		HTTPTestHelper::RequireQueryOk(con, "SET validate_external_file_cache='NO_VALIDATION'");
		file.extended_info->options["validate_external_file_cache"] = Value::BOOLEAN(true);
		can_reuse = false;
	}
	SECTION("NULL per-file validation is rejected") {
		file.extended_info->options["validate_external_file_cache"] = Value();
		invalid_option = true;
	}
	if (invalid_option) {
		REQUIRE_THROWS_WITH(fs.OpenFile(file, FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_DIRECT_IO),
		                    Catch::Contains("validate_external_file_cache") && Catch::Contains("expected a BOOLEAN"));
		REQUIRE(server.Observations().empty());
		HTTPTestHelper::RequireQueryOk(con, "ROLLBACK");
		return;
	}
	auto handle = fs.OpenFile(file, FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_DIRECT_IO);
	REQUIRE(handle->Cast<HTTPFileHandle>().CanReuseCachedData() == can_reuse);
	handle.reset();
	HTTPTestHelper::RequireQueryOk(con, "ROLLBACK");
}

static unique_ptr<FileHandle> OpenWithCachingMode(Connection &con, const string &path, const string &caching_mode,
                                                  bool full_download) {
	OpenFileInfo file(path);
	file.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	file.extended_info->options["force_full_download"] = Value::BOOLEAN(full_download);
	if (!caching_mode.empty()) {
		file.extended_info->options["caching_mode"] = Value(caching_mode);
	}
	auto &fs = FileSystem::GetFileSystem(*con.context);
	return fs.OpenFile(file, FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_DIRECT_IO);
}

TEST_CASE("HTTP files opened without caching keep nothing past their handle", "[httpfs][cache]") {
	const bool s3 = GENERATE(false, true);
	const bool full_download = GENERATE(false, true);
	const bool global_metadata_cache = GENERATE(false, true);
	CAPTURE(s3, full_download, global_metadata_cache);
	MockS3Server server {MockS3ServerConfig()};
	DuckDB db(nullptr);
	Connection con(db);
	HTTPTestHelper::Configure(db, con, 0);
	HTTPTestHelper::RequireQueryOk(con, string("SET enable_http_metadata_cache=") +
	                                        (global_metadata_cache ? "true" : "false"));
	if (s3) {
		HTTPTestHelper::RequireQueryOk(con, "CREATE SECRET caching_mode (TYPE S3, KEY_ID 'test-key', "
		                                    "SECRET 'test-secret', REGION 'us-east-1', ENDPOINT '" +
		                                        server.Endpoint() + "', URL_STYLE 'path', USE_SSL false)");
	}
	HTTPTestHelper::RequireQueryOk(con, "BEGIN TRANSACTION");
	const vector<pair<string, idx_t>> opens = {{"NO_CACHING", 1}, {"NO_CACHING", 2}, {"", 3},
	                                           {"", 3},           {"NO_CACHING", 4}, {"CACHE_REMOTE_ONLY", 4}};
	for (const auto &[caching_mode, expected_requests] : opens) {
		CAPTURE(caching_mode, expected_requests);
		auto handle = OpenWithCachingMode(con, s3 ? server.S3Path() : server.HTTPPath(), caching_mode, full_download);
		auto outcome = HTTPTestHelper::TryReadHandle(con, *handle, 0, server.ObjectData().size());
		INFO(outcome.error);
		REQUIRE_FALSE(outcome.failed);
		REQUIRE(outcome.data == server.ObjectData());
		weak_ptr<HTTPFileState> file_state = handle->Cast<HTTPFileHandle>().file_state;
		handle.reset();
		CHECK(file_state.expired() == (caching_mode == "NO_CACHING"));
		CHECK(HTTPTestHelper::CountRequests(server.Observations(), full_download ? "GET" : "HEAD", 200) ==
		      expected_requests);
	}
	const auto counters = HTTPState::TryGetState(*con.context)->GetCounters();
	CHECK(counters.head_count + counters.get_count == server.Observations().size());
	HTTPTestHelper::RequireQueryOk(con, "COMMIT");
}

TEST_CASE("A failed read without caching keeps the download other handles share", "[httpfs][cache][full-download]") {
	MockS3ServerConfig config;
	config.object.data = "AB";
	config.metadata.head_content_length = 3;
	config.range.behavior = MockS3RangeBehavior::IGNORE_RANGE;
	MockS3Server server(std::move(config));
	DuckDB db(nullptr);
	Connection con(db);
	HTTPTestHelper::Configure(db, con, 0);
	HTTPTestHelper::RequireQueryOk(con, "BEGIN TRANSACTION");
	auto handle = OpenWithCachingMode(con, server.HTTPPath(), "", true);
	REQUIRE(HTTPTestHelper::CountRequests(server.Observations(), "GET", 200) == 1);
	handle = OpenWithCachingMode(con, server.HTTPPath(), "NO_CACHING", false);
	auto outcome = HTTPTestHelper::TryReadHandle(con, *handle, 0, 1);
	REQUIRE(outcome.failed);
	REQUIRE(outcome.error.find("size reported by HEAD") != string::npos);
	REQUIRE(HTTPTestHelper::CountRequests(server.Observations(), "GET", 200) == 2);
	handle = OpenWithCachingMode(con, server.HTTPPath(), "", true);
	REQUIRE(HTTPTestHelper::CountRequests(server.Observations(), "GET", 200) == 2);
	handle.reset();
	HTTPTestHelper::RequireQueryOk(con, "ROLLBACK");
}

TEST_CASE("An unknown caching mode is refused before any request", "[httpfs][cache]") {
	MockS3Server server {MockS3ServerConfig()};
	DuckDB db(nullptr);
	Connection con(db);
	HTTPTestHelper::Configure(db, con, 0);
	HTTPTestHelper::RequireQueryOk(con, "BEGIN TRANSACTION");
	REQUIRE_THROWS_WITH(OpenWithCachingMode(con, server.HTTPPath(), "SOMETIMES", true),
	                    Catch::Contains("unrecognized value") && Catch::Contains("CachingMode"));
	REQUIRE(server.Observations().empty());
	HTTPTestHelper::RequireQueryOk(con, "ROLLBACK");
}

} // namespace duckdb
