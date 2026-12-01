#include "catch.hpp"

#include "s3/mock_s3_server.hpp"
#include "s3/s3_test_helper.hpp"

#include "s3/s3_auth.hpp"
#include "s3/s3_provider.hpp"

#include "duckdb.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "test_helpers.hpp"

namespace duckdb {

namespace {

static constexpr const char *SOURCE_BUCKET = "other-bucket";
static constexpr const char *SOURCE_PATH = "s3://other-bucket/source.bin";
static constexpr const char *SOURCE_REQUEST_PATH = "/other-bucket/source.bin";
static constexpr const char *OBJECT_REQUEST_PATH = "/refresh-bucket/object.bin";
static constexpr const char *SOURCE_DATA = "bytes of the source object";

static MockS3ServerConfig CopyServerConfig() {
	MockS3ServerConfig config;
	config.auth.stale_key_id = "NEVER_STALE";
	MockS3ObjectConfig source;
	source.bucket = SOURCE_BUCKET;
	source.key = "source.bin";
	source.data = SOURCE_DATA;
	config.extra_objects.push_back(std::move(source));
	return config;
}

static void ConfigureCopyTest(DuckDB &db, Connection &con) {
	S3TestHelper::LoadExtension(db);
	S3TestHelper::RequireQueryOk(con, "SET httpfs_connection_caching=false");
	S3TestHelper::RequireQueryOk(con, "SET enable_global_s3_configuration=false");
	S3TestHelper::RequireQueryOk(con, "SET http_retries=0");
	S3TestHelper::RequireQueryOk(con, "SET s3_enable_deprecated_url_parameters=true");
}

static void CreateCopySecret(Connection &con, const string &endpoint, const string &name, const string &type,
                             const string &scope, const string &key_id, const string &region) {
	const auto scope_option = scope.empty() ? string() : "SCOPE '" + scope + "', ";
	const auto endpoint_option = endpoint.empty() ? string() : "ENDPOINT '" + endpoint + "', ";
	S3TestHelper::RequireQueryOk(
	    con, StringUtil::Format("CREATE SECRET %s (TYPE %s, %sKEY_ID '%s', SECRET 'COPY_SECRET', REGION '%s', "
	                            "%sUSE_SSL false, URL_STYLE 'path')",
	                            name, type, scope_option, key_id, region, endpoint_option));
}

static void Copy(Connection &con, const string &source, const string &target) {
	S3TestHelper::RequireQueryOk(con, "BEGIN TRANSACTION");
	FileSystem::GetFileSystem(*con.context).CopyFile(source, target);
	S3TestHelper::RequireQueryOk(con, "COMMIT");
}

static void Move(Connection &con, const string &source, const string &target) {
	S3TestHelper::RequireQueryOk(con, "BEGIN TRANSACTION");
	FileSystem::GetFileSystem(*con.context).MoveFile(source, target);
	S3TestHelper::RequireQueryOk(con, "COMMIT");
}

static string ReadLocalFile(Connection &con, const string &path) {
	auto handle = FileSystem::GetFileSystem(*con.context).OpenFile(path, FileFlags::FILE_FLAGS_READ);
	string result(handle->GetFileSize(), '\0');
	handle->Read(*con.context, &result[0], result.size(), 0);
	return result;
}

static bool HasCopySource(const MockS3RequestObservation &observation) {
	return !MockS3HeaderValues(observation, "x-amz-copy-source").empty() ||
	       !MockS3HeaderValues(observation, "x-goog-copy-source").empty();
}

static MockS3RequestObservation RequireServerCopy(const MockS3Server &server, const string &header,
                                                  const string &copy_source) {
	auto observations = server.Observations();
	INFO(MockS3DescribeObservations(observations));
	REQUIRE(observations.size() == 1);
	auto &copy = observations[0];
	REQUIRE(copy.method == "PUT");
	REQUIRE(copy.path == OBJECT_REQUEST_PATH);
	REQUIRE(copy.status == 200);
	REQUIRE(copy.body_size == 0);
	REQUIRE(MockS3HeaderValues(copy, header) == vector<string> {copy_source});
	return copy;
}

static void RequireClientCopy(const MockS3Server &server, const string &version_id) {
	auto observations = server.Observations();
	INFO(MockS3DescribeObservations(observations));
	REQUIRE(server.UploadedObject() == SOURCE_DATA);
	bool read_source = false;
	for (const auto &observation : observations) {
		REQUIRE(observation.status < 300);
		REQUIRE_FALSE(HasCopySource(observation));
		if (observation.path == SOURCE_REQUEST_PATH) {
			REQUIRE(observation.version_id == version_id);
			read_source |= observation.method == "GET";
		} else {
			REQUIRE(observation.path == OBJECT_REQUEST_PATH);
		}
	}
	REQUIRE(read_source);
}

static void RequireSameFileRefused(Connection &con, const MockS3Server &server, const string &target) {
	auto &fs = FileSystem::GetFileSystem(*con.context);
	S3TestHelper::RequireQueryOk(con, "BEGIN TRANSACTION");
	REQUIRE_THROWS_WITH(fs.CopyFile(S3TestHelper::S3_PATH, target), Catch::Contains("are the same file"));
	REQUIRE_THROWS_WITH(fs.MoveFile(S3TestHelper::S3_PATH, target), Catch::Contains("are the same file"));
	S3TestHelper::RequireQueryOk(con, "COMMIT");
	REQUIRE(server.Observations().empty());
}

static S3AuthParams ResolveStore(S3ProviderType type, const string &endpoint, const string &region,
                                 const string &key_id) {
	const char *prefix = type == S3ProviderType::GCS ? "gcs://" : type == S3ProviderType::R2 ? "r2://" : "s3://";
	S3AuthConfig config;
	config.route = {type, prefix, S3UrlSchemeOrigin::BUILTIN};
	config.endpoint = endpoint;
	config.endpoint_mode = S3EndpointMode::EXPLICIT;
	config.credentials.region = region;
	config.credentials.access_key_id = key_id;
	config.credentials.secret_access_key = "secret";
	return S3AuthResolver::Resolve(std::move(config), string(prefix) + "bucket/key");
}

} // namespace

TEST_CASE("S3 bucket namespaces are told apart by host and AWS partition, server copies also by provider and "
          "credentials",
          "[httpfs][s3][copy]") {
	const auto aws = ResolveStore(S3ProviderType::S3, "s3.amazonaws.com", "us-east-1", "key");
	REQUIRE(aws.CanServerCopyTo(ResolveStore(S3ProviderType::S3, "s3.amazonaws.com", "eu-west-1", "key")));
	REQUIRE(aws.CanServerCopyTo(ResolveStore(S3ProviderType::S3, "s3.eu-west-1.amazonaws.com", "eu-west-1", "key")));
	REQUIRE_FALSE(aws.CanServerCopyTo(ResolveStore(S3ProviderType::S3, "s3.amazonaws.com", "us-east-1", "other")));
	REQUIRE_FALSE(aws.CanServerCopyTo(ResolveStore(S3ProviderType::S3, "storage.example.com", "us-east-1", "key")));
	REQUIRE_FALSE(aws.SameBucketNamespace(
	    ResolveStore(S3ProviderType::S3, "s3.us-gov-west-1.amazonaws.com", "us-gov-west-1", "key")));
	const auto china = ResolveStore(S3ProviderType::S3, "s3.amazonaws.com", "cn-north-1", "key");
	REQUIRE_FALSE(aws.SameBucketNamespace(china));
	REQUIRE(
	    china.CanServerCopyTo(ResolveStore(S3ProviderType::S3, "s3.cn-north-1.amazonaws.com.cn", "cn-north-1", "key")));

	const auto example = ResolveStore(S3ProviderType::S3, "storage.example.com", "us-east-1", "key");
	REQUIRE(example.CanServerCopyTo(ResolveStore(S3ProviderType::S3, "storage.example.com", "eu-west-1", "key")));
	REQUIRE(
	    example.CanServerCopyTo(ResolveStore(S3ProviderType::S3, "http://storage.example.com", "us-east-1", "key")));
	const auto other_key = ResolveStore(S3ProviderType::S3, "storage.example.com", "us-east-1", "other");
	REQUIRE_FALSE(example.CanServerCopyTo(other_key));
	REQUIRE(example.SameBucketNamespace(other_key));
	REQUIRE_FALSE(example.CanServerCopyTo(ResolveStore(S3ProviderType::S3, "other.example.com", "us-east-1", "key")));
	const auto gcs_profile = ResolveStore(S3ProviderType::GCS, "storage.example.com", "auto", "key");
	REQUIRE_FALSE(example.CanServerCopyTo(gcs_profile));
	REQUIRE(example.SameBucketNamespace(gcs_profile));

	const auto r2 = ResolveStore(S3ProviderType::R2, "account.r2.cloudflarestorage.com", "auto", "key");
	REQUIRE(r2.CanServerCopyTo(ResolveStore(S3ProviderType::S3, "account.r2.cloudflarestorage.com", "auto", "key")));
	REQUIRE_FALSE(
	    r2.CanServerCopyTo(ResolveStore(S3ProviderType::R2, "other.r2.cloudflarestorage.com", "auto", "key")));
}

TEST_CASE("S3 CopyFile copies an object on the server within one store", "[httpfs][s3][copy]") {
	MockS3Server server(CopyServerConfig());
	DuckDB db(nullptr);
	Connection con(db);
	ConfigureCopyTest(db, con);
	CreateCopySecret(con, server.Endpoint(), "copy_source", "S3", "s3://other-bucket/", "COPY_KEY", "eu-west-1");
	CreateCopySecret(con, server.Endpoint(), "copy_target", "S3", "s3://refresh-bucket/", "COPY_KEY", "us-east-1");
	Copy(con, SOURCE_PATH, S3TestHelper::S3_PATH);
	auto copy = RequireServerCopy(server, "x-amz-copy-source", SOURCE_REQUEST_PATH);
	REQUIRE(copy.region == "us-east-1");
}

TEST_CASE("S3 CopyFile copies between stores through the client", "[httpfs][s3][copy]") {
	auto config = CopyServerConfig();
	config.auth.bucket_key_ids = {{SOURCE_BUCKET, {"SOURCE_KEY"}}, {S3TestHelper::BUCKET, {"TARGET_KEY"}}};
	MockS3Server server(std::move(config));
	DuckDB db(nullptr);
	Connection con(db);
	ConfigureCopyTest(db, con);
	CreateCopySecret(con, server.Endpoint(), "copy_source", "S3", "s3://other-bucket/", "SOURCE_KEY", "us-east-1");
	CreateCopySecret(con, server.Endpoint(), "copy_target", "S3", "s3://refresh-bucket/", "TARGET_KEY", "us-east-1");
	Copy(con, SOURCE_PATH, S3TestHelper::S3_PATH);
	RequireClientCopy(server, string());
}

TEST_CASE("S3 CopyFile copies to another file system through the client", "[httpfs][s3][copy]") {
	MockS3Server server(CopyServerConfig());
	DuckDB db(nullptr);
	Connection con(db);
	ConfigureCopyTest(db, con);
	CreateCopySecret(con, server.Endpoint(), "copy_secret", "S3", "", "COPY_KEY", "us-east-1");
	const auto local_path = TestCreatePath("httpfs_copy_" + S3TestHelper::NextTestId() + ".bin");
	Copy(con, S3TestHelper::S3_PATH, local_path);
	REQUIRE(ReadLocalFile(con, local_path) == server.ObjectData());
	auto observations = server.Observations();
	INFO(MockS3DescribeObservations(observations));
	REQUIRE_FALSE(observations.empty());
	for (const auto &observation : observations) {
		REQUIRE((observation.method == "HEAD" || observation.method == "GET"));
		REQUIRE(observation.path == OBJECT_REQUEST_PATH);
	}
	TestDeleteFile(local_path);
}

TEST_CASE("S3 MoveFile moves an object on the server within one store", "[httpfs][s3][copy]") {
	MockS3Server server(CopyServerConfig());
	DuckDB db(nullptr);
	Connection con(db);
	ConfigureCopyTest(db, con);
	CreateCopySecret(con, server.Endpoint(), "copy_secret", "S3", "", "COPY_KEY", "us-east-1");
	Move(con, SOURCE_PATH, S3TestHelper::S3_PATH);
	auto observations = server.Observations();
	INFO(MockS3DescribeObservations(observations));
	REQUIRE(observations.size() == 2);
	REQUIRE(observations[0].method == "PUT");
	REQUIRE(observations[0].path == OBJECT_REQUEST_PATH);
	REQUIRE(MockS3HeaderValues(observations[0], "x-amz-copy-source") == vector<string> {SOURCE_REQUEST_PATH});
	REQUIRE(observations[1].method == "DELETE");
	REQUIRE(observations[1].path == SOURCE_REQUEST_PATH);
	REQUIRE(observations[1].status == 204);
}

TEST_CASE("S3 MoveFile to another file system copies through the client, then deletes", "[httpfs][s3][copy]") {
	MockS3Server server(CopyServerConfig());
	DuckDB db(nullptr);
	Connection con(db);
	ConfigureCopyTest(db, con);
	CreateCopySecret(con, server.Endpoint(), "copy_secret", "S3", "", "COPY_KEY", "us-east-1");
	const auto local_path = TestCreatePath("httpfs_move_" + S3TestHelper::NextTestId() + ".bin");
	Move(con, S3TestHelper::S3_PATH, local_path);
	REQUIRE(ReadLocalFile(con, local_path) == server.ObjectData());
	auto observations = server.Observations();
	INFO(MockS3DescribeObservations(observations));
	REQUIRE(observations.size() >= 2);
	for (idx_t i = 0; i + 1 < observations.size(); i++) {
		REQUIRE((observations[i].method == "HEAD" || observations[i].method == "GET"));
	}
	REQUIRE(observations.back().method == "DELETE");
	REQUIRE(observations.back().path == OBJECT_REQUEST_PATH);
	REQUIRE(observations.back().status == 204);
	TestDeleteFile(local_path);
}

TEST_CASE("S3 CopyFile and MoveFile refuse an object onto itself", "[httpfs][s3][copy]") {
	MockS3Server server(CopyServerConfig());
	DuckDB db(nullptr);
	Connection con(db);
	ConfigureCopyTest(db, con);

	SECTION("through its URL forms") {
		CreateCopySecret(con, server.Endpoint(), "copy_secret", "S3", "", "COPY_KEY", "us-east-1");
		RequireSameFileRefused(con, server, S3TestHelper::S3_PATH);
		RequireSameFileRefused(con, server, "s3a://refresh-bucket/object.bin?s3_url_style=vhost&s3_region=eu-west-1");
	}

	SECTION("through secrets with different keys on one endpoint") {
		CreateCopySecret(con, server.Endpoint(), "first_secret", "S3", "s3://refresh-bucket/", "FIRST_KEY",
		                 "us-east-1");
		CreateCopySecret(con, server.Endpoint(), "second_secret", "S3", "s3a://refresh-bucket/", "SECOND_KEY",
		                 "us-east-1");
		RequireSameFileRefused(con, server, "s3a://refresh-bucket/object.bin");
	}

	SECTION("through the automatic and an explicit AWS endpoint") {
		S3TestHelper::RequireQueryOk(con, StringUtil::Format("SET http_proxy='http://%s'", server.Endpoint()));
		CreateCopySecret(con, "", "copy_secret", "S3", "", "COPY_KEY", "us-east-1");
		RequireSameFileRefused(con, server, "s3://refresh-bucket/object.bin?s3_endpoint=s3.eu-west-1.amazonaws.com");
	}

	SECTION("through s3:// on the GCS endpoint and gcs://") {
		S3TestHelper::RequireQueryOk(con, StringUtil::Format("SET http_proxy='http://%s'", server.Endpoint()));
		CreateCopySecret(con, "storage.googleapis.com", "s3_secret", "S3", "", "COPY_KEY", "auto");
		CreateCopySecret(con, "", "gcs_secret", "GCS", "", "COPY_KEY", "auto");
		RequireSameFileRefused(con, server, "gcs://refresh-bucket/object.bin");
	}
}

TEST_CASE("S3 CopyFile copies the version its source names", "[httpfs][s3][copy][s3-version]") {
	MockS3Server server(CopyServerConfig());
	DuckDB db(nullptr);
	Connection con(db);
	ConfigureCopyTest(db, con);

	SECTION("an S3 version id is sent in the copy source") {
		CreateCopySecret(con, server.Endpoint(), "copy_secret", "S3", "", "COPY_KEY", "us-east-1");
		Copy(con, string(SOURCE_PATH) + "?s3_version_id=chosen%2Fversion", S3TestHelper::S3_PATH);
		RequireServerCopy(server, "x-amz-copy-source", "/other-bucket/source.bin?versionId=chosen%2Fversion");
	}

	SECTION("a version is copied onto its own object") {
		CreateCopySecret(con, server.Endpoint(), "copy_secret", "S3", "", "COPY_KEY", "us-east-1");
		Copy(con, string(S3TestHelper::S3_PATH) + "?s3_version_id=v1", S3TestHelper::S3_PATH);
		RequireServerCopy(server, "x-amz-copy-source", "/refresh-bucket/object.bin?versionId=v1");
	}

	SECTION("a GCS generation is sent in its own header") {
		CreateCopySecret(con, server.Endpoint(), "copy_secret", "GCS", "", "COPY_KEY", "auto");
		Copy(con, "gcs://other-bucket/source.bin?gcs_generation=123", "gcs://refresh-bucket/object.bin");
		auto copy = RequireServerCopy(server, "x-goog-copy-source", SOURCE_REQUEST_PATH);
		REQUIRE(MockS3HeaderValues(copy, "x-goog-copy-source-generation") == vector<string> {"123"});
		REQUIRE(MockS3HeaderValues(copy, "x-amz-copy-source").empty());
	}

	SECTION("a store that cannot copy a version reads it through the client") {
		CreateCopySecret(con, server.Endpoint(), "copy_secret", "R2", "", "COPY_KEY", "auto");
		Copy(con, "r2://other-bucket/source.bin?s3_version_id=v1", "r2://refresh-bucket/object.bin");
		RequireClientCopy(server, "v1");
	}

	SECTION("a versioned source is not moved") {
		CreateCopySecret(con, server.Endpoint(), "copy_secret", "S3", "", "COPY_KEY", "us-east-1");
		const auto local_path = TestCreatePath("httpfs_move_" + S3TestHelper::NextTestId() + ".bin");
		S3TestHelper::RequireQueryOk(con, "BEGIN TRANSACTION");
		for (const auto &target : {string(S3TestHelper::S3_PATH), local_path}) {
			REQUIRE_THROWS_WITH(
			    FileSystem::GetFileSystem(*con.context).MoveFile(string(SOURCE_PATH) + "?s3_version_id=v1", target),
			    Catch::Contains("s3_version_id is only supported for reading"));
		}
		S3TestHelper::RequireQueryOk(con, "COMMIT");
		REQUIRE(server.Observations().empty());
	}
}

} // namespace duckdb
