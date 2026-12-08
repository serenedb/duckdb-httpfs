#include "s3/s3fs.hpp"

#include "s3/s3_list.hpp"
#include "s3/s3_provider.hpp"
#include "s3/s3_upload_session.hpp"
#include "s3/s3_url.hpp"
#include "s3/s3_xml_response.hpp"

#include "duckdb/common/helper.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/logging/file_system_logger.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/storage/buffer_manager.hpp"

namespace duckdb {

S3FileSystem::S3FileSystem(BufferManager &buffer_manager_p) : buffer_manager(buffer_manager_p) {
}

S3FileHandle::UploadClaim::UploadClaim(S3FileHandle &handle_p, optional_ptr<S3UploadSession> session_p)
    : handle(handle_p), session(session_p) {
}

S3FileHandle::UploadClaim::UploadClaim(UploadClaim &&other) noexcept : handle(other.handle), session(other.session) {
	other.session = nullptr;
}

S3FileHandle::UploadClaim::~UploadClaim() {
	if (session) {
		handle.get().ReleaseUpload();
	}
}

S3FileHandle::S3FileHandle(BaseFileSystem &fs, const OpenFileInfo &file, FileOpenFlags flags,
                           shared_ptr<HTTPRequestSession> request_session_p, const S3AuthParams &auth_params_p,
                           const S3UploadConfig &upload_config,
                           optional<S3MultipartUploadPolicy> multipart_upload_policy)
    : HTTPFileHandle(fs, file, flags, std::move(request_session_p),
                     file.extended_info ? auth_params_p.GetProvider().ReadObjectVersion(*file.extended_info)
                                        : HTTPObjectVersion()),
      requested_version(S3Url::Parse(file.path, auth_params_p).GetObjectVersion()) {
	if (flags.OpenForWriting() && requested_version.IsSet()) {
		throw NotImplementedException("%s is only supported for reading",
		                              S3Provider::GetVersionParameterName(requested_version.GetType()));
	}
	auto captured = request_session->Capture();
	request_session->TryPublish(captured.snapshot,
	                            make_shared_ptr<S3RequestSnapshot>(captured.snapshot->Params(), auth_params_p, file,
	                                                               weak_ptr<ClientContext>(), true, false, 0,
	                                                               std::move(multipart_upload_policy)));
	auto_fallback_to_full_file_download = false;
	if (flags.OpenForReading() && flags.OpenForWriting()) {
		throw NotImplementedException("Cannot open an HTTP file for both reading and writing");
	} else if (flags.OpenForAppending()) {
		throw NotImplementedException("Cannot open an HTTP file for appending");
	}
	if (file.extended_info) {
		auto entry = file.extended_info->options.find("s3_region");
		if (entry != file.extended_info->options.end()) {
			SetRegion(entry->second.ToString());
		}
	}
	if (flags.OpenForWriting()) {
		upload_session = make_uniq<S3UploadSession>(fs.Cast<S3FileSystem>(), request_session, file.path, upload_config);
	}
}

HTTPReadConfig S3FileHandle::BuildReadConfig() const {
	auto result = HTTPFileHandle::BuildReadConfig();
	if (requested_version.IsSet()) {
		result.object_version = requested_version;
	} else if (GetObjectVersion().GetType() == HTTPObjectVersionType::GCS_GENERATION) {
		if (result.validate_etag) {
			result.condition.type = HTTPReadConditionType::GCS_GENERATION_MATCH;
			result.condition.value = GetObjectVersion().GetValue();
			result.validate_etag = false;
		}
	} else if (request_session->Capture().snapshot->Params().s3_version_id_pinning) {
		result.object_version = GetObjectVersion();
	}
	if (result.object_version.IsSet()) {
		result.condition = {};
		if (result.object_version.GetType() == HTTPObjectVersionType::GCS_GENERATION) {
			result.validate_etag = false;
		}
	}
	return result;
}

HTTPObjectVersion S3FileHandle::ReadObjectVersion(const HTTPHeaders &headers) const {
	auto captured = request_session->Capture();
	auto version = captured.snapshot->Cast<S3RequestSnapshot>().auth_params.GetProvider().ReadObjectVersion(headers);
	if (version.GetType() == HTTPObjectVersionType::S3_VERSION_ID &&
	    !captured.snapshot->Params().s3_version_id_pinning) {
		return {};
	}
	return version;
}

string S3FileSystem::GetVersionTag(FileHandle &handle) {
	auto &s3_handle = handle.Cast<S3FileHandle>();
	auto captured = s3_handle.request_session->Capture();
	return captured.snapshot->Cast<S3RequestSnapshot>().auth_params.GetProvider().GetVersionTag(
	    s3_handle.GetObjectVersion(), s3_handle.etag);
}

shared_ptr<const HTTPRequestSnapshot> S3FileHandle::CreateRequestSnapshot(const HTTPFSParams &params) const {
	auto captured = request_session->Capture();
	auto &s3_snapshot = captured.snapshot->Cast<S3RequestSnapshot>();
	return s3_snapshot.Copy(params);
}

S3FileHandle::~S3FileHandle() {
	try {
		AbortUpload();
	} catch (...) { // NOLINT: a destructor cannot report the failed abort
	}
}

void S3FileHandle::SetRegion(const string &region) {
	string previous_region;
	S3RequestExecutor::SetSessionRegion(*request_session, region, previous_region);
}

void S3FileHandle::Close() {
	FinalizeUpload();
}

void S3FileHandle::FinalizeUpload() {
	auto upload_claim = ClaimUpload(false);
	if (upload_claim) {
		auto uploaded_etag = upload_claim.Get().Finalize();
		if (!uploaded_etag.empty()) {
			etag = std::move(uploaded_etag);
		}
	}
}

S3FileHandle::UploadClaim S3FileHandle::ClaimUpload(bool write) {
	annotated_lock_guard<annotated_mutex> guard(upload_lock);
	if (upload_state != UploadState::ACTIVE) {
		if (write) {
			throw IOException("Cannot write to an aborted S3 upload");
		}
		throw IOException("Cannot finalize an aborted S3 upload");
	}
	if (!upload_session) {
		if (write) {
			throw InternalException("S3 write handle has no upload session");
		}
		return UploadClaim(*this, nullptr);
	}
	active_upload_calls++;
	return UploadClaim(*this, upload_session);
}

void S3FileHandle::ReleaseUpload() {
	annotated_lock_guard<annotated_mutex> guard(upload_lock);
	D_ASSERT(active_upload_calls > 0);
	active_upload_calls--;
}

void S3FileHandle::AbortUpload() {
	optional_ptr<S3UploadSession> session;
	{
		annotated_unique_lock<annotated_mutex> guard(upload_lock);
		auto settled = [&]() DUCKDB_NO_THREAD_SAFETY_ANALYSIS {
			return upload_state != UploadState::ABORTING;
		};
		upload_lock.Await(absl::Condition(&settled));
		if (upload_state == UploadState::ABORTED || !upload_session) {
			return;
		}
		upload_state = UploadState::ABORTING;
		session = upload_session;
	}

	std::exception_ptr abort_error;
	bool terminal_abort = true;
	try {
		terminal_abort = session->Abort();
	} catch (...) {
		abort_error = std::current_exception();
	}

	unique_ptr<S3UploadSession> detached_session;
	{
		annotated_unique_lock<annotated_mutex> guard(upload_lock);
		if (!terminal_abort) {
			upload_state = UploadState::ACTIVE;
			return;
		}
		auto drained = [&]() DUCKDB_NO_THREAD_SAFETY_ANALYSIS {
			return active_upload_calls == 0;
		};
		upload_lock.Await(absl::Condition(&drained));
		detached_session = std::move(upload_session);
		upload_state = UploadState::ABORTED;
	}
	detached_session.reset();

	if (abort_error) {
		std::rethrow_exception(abort_error);
	}
}

EncryptionUtil &S3FileSystem::GetEncryptionUtil() {
	auto &config = DBConfig::GetConfig(GetBufferManager().GetDatabase());
	if (!config.encryption_util) {
		throw InternalException("HTTPFS encryption util has not been initialized");
	}
	return *config.encryption_util;
}

BufferManager &S3FileSystem::GetBufferManager() {
	return buffer_manager;
}

unique_ptr<HTTPFileHandle> S3FileSystem::CreateHandle(const OpenFileInfo &file, FileOpenFlags flags, Context &context) {
	FileLookupInfo info(file);
	auto auth_params = S3AuthResolver::Resolve(context, info);

	auto request_session = HTTPRequestSession::Create(context, info);
	S3UploadConfig upload_config;
	optional<S3MultipartUploadPolicy> multipart_upload_policy;
	if (flags.OpenForWriting()) {
		multipart_upload_policy = auth_params.GetProvider().GetMultipartUploadPolicy();
		upload_config = S3UploadConfig::ReadFrom(context, auth_params.GetProvider());
		upload_config.exclusive = flags.ExclusiveCreate();
	}

	return make_uniq<S3FileHandle>(*this, file, flags, std::move(request_session), auth_params, upload_config,
	                               std::move(multipart_upload_policy));
}

void S3FileHandle::InitializeFromCacheEntry(const HTTPMetadataCacheEntry &cache_entry) {
	HTTPFileHandle::InitializeFromCacheEntry(cache_entry);
	auto entry = cache_entry.properties.find("s3_region");
	if (entry != cache_entry.properties.end()) {
		SetRegion(entry->second);
	}
}

HTTPMetadataCacheEntry S3FileHandle::GetCacheEntry() const {
	auto result = HTTPFileHandle::GetCacheEntry();
	auto captured = request_session->Capture();
	auto &snapshot = captured.snapshot->Cast<S3RequestSnapshot>();
	if (snapshot.region_redirected) {
		D_ASSERT(!snapshot.auth_params.GetCredentials().region.empty());
		result.properties["s3_region"] = snapshot.auth_params.GetCredentials().region;
	}
	return result;
}

void S3FileHandle::Initialize(const OpenFileInfo &file, Context &context) {
	auto client_context = context.TryGetClientContext();
	auto refresh_enabled = S3RequestExecutor::CredentialRefreshEnabled(context);
	{
		auto captured = request_session->Capture();
		auto &snapshot = captured.snapshot->Cast<S3RequestSnapshot>();
		weak_ptr<ClientContext> weak_context;
		weak_ptr<DatabaseInstance> weak_database;
		if (client_context && refresh_enabled) {
			weak_context = client_context->shared_from_this();
		} else if (refresh_enabled) {
			weak_database = context.GetDatabase().shared_from_this();
		}
		auto replacement = snapshot.Copy();
		replacement->client_context = std::move(weak_context);
		replacement->database = std::move(weak_database);
		replacement->credential_refresh_enabled = refresh_enabled;
		request_session->TryPublish(captured.snapshot, std::move(replacement));
	}
	HTTPFileHandle::Initialize(file, context);
}

bool S3FileSystem::CanHandleFile(const string &fpath) {
	// This runs for every path the VFS probes, so keep local paths and built-in schemes off the
	// setting lookup, which takes the database-wide settings lock
	if (S3UrlScheme::TryMatch(fpath)) {
		return true;
	}
	if (fpath.find("://") == string::npos) {
		return false;
	}
	auto &config = DBConfig::GetConfig(GetBufferManager().GetDatabase());
	return S3UrlScheme::TryMatch(fpath, S3UrlScheme::GetAliasPrefixes(config)).has_value();
}

bool S3FileSystem::OnDiskFile(FileHandle &) {
	return false;
}

FileWriteMode S3FileSystem::GetWriteMode(FileHandle &) {
	return FileWriteMode::CONCURRENT_SEQUENTIAL;
}

S3AuthParams S3FileSystem::ResolveDirectory(Context &context, const string &directory,
                                            const S3AuthResolveOptions &options, FileLookupInfo &info) {
	auto path_options = options;
	auto query = directory.size();
	if (directory.find('?') != string::npos) {
		info = {directory};
		const auto directory_params = S3AuthResolver::Resolve(context, info, options);
		query = S3Url::GetDisplayUrl(directory, directory_params).size();
		path_options.compatibility_mode = directory_params.GetURLParams().compatibility_mode;
	}
	auto sep = PathSeparator(directory);
	auto path = directory.substr(0, query);
	StringUtil::RTrim(path, sep);
	info = {path + sep + directory.substr(query)};
	return S3AuthResolver::Resolve(context, info, path_options);
}

FileExistence S3FileSystem::TryDirectoryExists(Context &context, const string &directory,
                                               optional_ptr<ErrorData> error) {
	try {
		FileLookupInfo info;
		auto auth_params = ResolveDirectory(context, directory, S3AuthResolveOptions::ForOperation(context), info);
		const auto &path = info.file.path;
		if (S3Url::Parse(path, auth_params).GetKey().empty()) {
			return FileExistence::EXISTS;
		}
		auto marker = TryFileExists(context, path, error);
		if (marker != FileExistence::MISSING) {
			return marker;
		}
		auto session = S3RequestExecutor::CreateSession(context, info.file, auth_params);
		auto response = AWSListObjectV2::Request(GetEncryptionUtil(), *session, path, "", S3ListMode::FLAT, 1);
		return response.objects.empty() ? FileExistence::MISSING : FileExistence::EXISTS;
	} catch (std::exception &ex) {
		return ClassifyExistenceFailure(ex, error);
	}
}

static bool SetCopySource(const ParsedS3Url &source, const S3Provider &provider, HTTPHeaders &headers) {
	const auto gcs = provider.GetType() == S3ProviderType::GCS;
	auto copy_source = "/" + source.GetBucket() + "/" + S3Url::Encode(source.GetKey(), S3URLEncodeMode::PATH);
	const auto &version = source.GetObjectVersion();
	switch (version.GetType()) {
	case HTTPObjectVersionType::NONE:
		break;
	case HTTPObjectVersionType::S3_VERSION_ID:
		if (provider.GetCompatibilityProfile() != S3CompatibilityProfile::S3) {
			return false;
		}
		copy_source += "?versionId=" + S3Url::Encode(version.GetValue(), S3URLEncodeMode::QUERY_COMPONENT);
		break;
	case HTTPObjectVersionType::GCS_GENERATION:
		if (!gcs) {
			return false;
		}
		headers.Set("x-goog-copy-source-generation", version.GetValue());
		break;
	}
	headers.Set(gcs ? "x-goog-copy-source" : "x-amz-copy-source", copy_source);
	return true;
}

void S3FileSystem::CopyFile(Context &context, const string &source, const string &target) {
	RefuseSameFile(context, source, target);
	if (!CanHandleFile(target)) {
		CopyFileThrough(context, source, target, nullptr);
	} else if (!TryCopyObject(context, source, target)) {
		CopyFileThrough(context, source, target, this);
	}
}

bool S3FileSystem::TryCopyObject(Context &context, const string &source, const string &target) {
	const auto options = S3AuthResolveOptions::ForOperation(context);
	FileLookupInfo source_info = {source};
	const auto source_params = S3AuthResolver::Resolve(context, source_info, options);
	FileLookupInfo info = {target};
	auto auth_params = S3AuthResolver::Resolve(context, info, options);
	HTTPHeaders headers;
	if (!source_params.CanServerCopyTo(auth_params) ||
	    !SetCopySource(S3Url::Parse(source, source_params), auth_params.GetProvider(), headers)) {
		return false;
	}
	EraseGlobalCacheEntry(target);
	if (const auto &key = source_params.GetRequestOptions().sse_customer_key) {
		headers.Set("x-amz-copy-source-server-side-encryption-customer-algorithm", "AES256");
		headers.Set("x-amz-copy-source-server-side-encryption-customer-key", key->GetKey());
		headers.Set("x-amz-copy-source-server-side-encryption-customer-key-md5", key->GetKeyMD5());
	}
	auto session = S3RequestExecutor::CreateSession(context, info.file, auth_params);
	auto copied =
	    PutRequest(*session, S3RequestOperation::COPY_OBJECT, target, {}, S3RequestQuery(), std::move(headers));
	auto &response = *copied.response;
	HTTPFSUtil::ThrowIfRequestError(response, RequestType::PUT_REQUEST, copied.context.display_url);
	S3XMLError error;
	if (response.status != HTTPStatusCode::OK_200 || S3XMLResponseParser::TryParseError(response.body, error)) {
		throw S3RequestUtil::GetRequestError(copied.context, response);
	}
	return true;
}

void S3FileSystem::MoveFile(Context &context, const string &source, const string &target) {
	RefuseSameFile(context, source, target);
	FileLookupInfo info = {source};
	const auto parsed_source = S3Url::Parse(source, S3AuthResolver::Resolve(context, info));
	if (parsed_source.GetObjectVersion().IsSet()) {
		throw NotImplementedException("%s is only supported for reading",
		                              S3Provider::GetVersionParameterName(parsed_source.GetObjectVersion().GetType()));
	}
	CopyFile(context, source, target);
	RemoveFile(context, source);
}

bool S3FileSystem::IsSameFile(Context &context, const string &path, const string &other) {
	if (!CanHandleFile(other)) {
		return false;
	}
	FileLookupInfo path_info = {path};
	const auto path_params = S3AuthResolver::Resolve(context, path_info);
	FileLookupInfo other_info = {other};
	const auto other_params = S3AuthResolver::Resolve(context, other_info);
	if (!path_params.SameBucketNamespace(other_params)) {
		return false;
	}
	const auto parsed_path = S3Url::Parse(path, path_params);
	const auto parsed_other = S3Url::Parse(other, other_params);
	const auto &version = parsed_path.GetObjectVersion();
	const auto &other_version = parsed_other.GetObjectVersion();
	return parsed_path.GetBucket() == parsed_other.GetBucket() && parsed_path.GetKey() == parsed_other.GetKey() &&
	       version.GetType() == other_version.GetType() && version.GetValue() == other_version.GetValue();
}

void S3FileSystem::CreateDirectory(Context &context, const string &directory) {
	CreateDirectoryExtended(context, directory, {CreateDirectoryMode::SINGLE});
}

bool S3FileSystem::CreateDirectoryExtended(Context &context, const string &directory, const CreateDirectoryOptions &) {
	FileLookupInfo info;
	auto auth_params = ResolveDirectory(context, directory, S3AuthResolveOptions::ForOperation(context), info);
	const auto &path = info.file.path;
	if (S3Url::Parse(path, auth_params).GetKey().empty()) {
		return false;
	}
	static constexpr const char *CREATE_ID = "x-amz-meta-sdb-create-id";
	const auto create_id = UUID::ToString(UUID::GenerateRandomUUID());
	HTTPHeaders headers;
	headers.Set("If-None-Match", "*");
	headers.Set(CREATE_ID, create_id);
	if (S3UploadConfig::ChecksumEnabled(context, auth_params.GetProvider())) {
		headers.Set("x-amz-checksum-crc32c", S3UploadSession::EncodeChecksum(absl::crc32c_t {0}));
	}
	auto verify = [](const S3RequestResult &result, RequestType request_type) {
		auto &response = *result.response;
		HTTPFSUtil::ThrowIfRequestError(response, request_type, result.context.display_url);
		if (response.status != HTTPStatusCode::OK_200) {
			throw S3RequestUtil::GetRequestError(result.context, response);
		}
	};
	auto session = S3RequestExecutor::CreateSession(context, info.file, auth_params);
	auto created = PutRequest(*session, S3RequestOperation::PUT_OBJECT, path, {}, S3RequestQuery(), std::move(headers));
	if (created.response->status != HTTPStatusCode::PreconditionFailed_412) {
		verify(created, RequestType::PUT_REQUEST);
		return true;
	}
	auto marker = S3RequestExecutor::RunSession(
	    GetEncryptionUtil(), *session, S3RequestSpec {path, S3RequestOperation::HEAD_OBJECT, {}, "", "", ""},
	    [&](S3RequestData &request_data) {
		    auto &params = request_data.http_params->Cast<HTTPFSParams>();
		    auto response =
		        RunHeadRequest(request_data.target, request_data.headers, params, [&](BaseRequest &request) {
			        return S3RequestExecutor::SendSessionRequest(*session, request_data, request);
		        });
		    return HTTPResultBase {std::move(response)};
	    });
	if (marker.response->status == HTTPStatusCode::NotFound_404) {
		return false;
	}
	verify(marker, RequestType::HEAD_REQUEST);
	auto &marker_headers = marker.response->headers;
	return marker_headers.HasHeader(CREATE_ID) && marker_headers.GetHeaderValue(CREATE_ID) == create_id;
}

bool S3FileSystem::SupportsListFilesExtended() const {
	return true;
}

bool S3FileSystem::SupportsGlobExtended() const {
	return true;
}

void S3FileSystem::FileSync(FileHandle &handle) {
	auto &s3fh = handle.Cast<S3FileHandle>();
	s3fh.FinalizeUpload();
}

void S3FileSystem::AbortFileWrite(FileHandle &handle) {
	auto &s3fh = handle.Cast<S3FileHandle>();
	s3fh.AbortUpload();
}

void S3FileSystem::Write(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) {
	if (nr_bytes < 0) {
		throw InternalException("S3 write size cannot be negative");
	}
	WriteAt(handle, const_data_ptr_cast(buffer), NumericCast<idx_t>(nr_bytes), location, 0, nullptr);
}

void S3FileSystem::WriteHeld(FileHandle &handle, data_ptr_t buffer, idx_t nr_bytes, idx_t location, uint32_t crc32c,
                             unique_ptr<FileWriteHold> hold) {
	WriteAt(handle, buffer, nr_bytes, location, crc32c, std::move(hold));
}

void S3FileSystem::WriteAt(FileHandle &handle, const_data_ptr_t data, idx_t write_size, idx_t location, uint32_t crc32c,
                           unique_ptr<FileWriteHold> hold) {
	auto &s3fh = handle.Cast<S3FileHandle>();
	if (!s3fh.flags.OpenForWriting()) {
		throw InternalException("Write called on file not opened in write mode");
	}
	auto upload_claim = s3fh.ClaimUpload(true);
	auto write_claim = upload_claim.Get().Write(data, write_size, location, absl::crc32c_t {crc32c}, std::move(hold));
	{
		annotated_lock_guard<annotated_mutex> guard(s3fh.cursor_mutex);
		auto write_end = location + write_size;
		s3fh.file_offset = MaxValue(s3fh.file_offset, write_end);
		s3fh.length = MaxValue(s3fh.length, write_end);
	}
	write_claim.Finish();

	DUCKDB_LOG_FILE_SYSTEM_WRITE(handle, write_size, location);
}

string S3FileSystem::GetName() const {
	return "S3FileSystem";
}

} // namespace duckdb
