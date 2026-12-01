#pragma once

#include "duckdb/common/chrono.hpp"
#include "duckdb/common/file_lookup_info.hpp"
#include "duckdb/main/context.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "http/httpfs.hpp"
#include "s3/s3_request.hpp"
#include "s3/s3_settings.hpp"

#include <exception>
#include <unordered_map>

#undef RemoveDirectory

namespace duckdb {

class S3FileSystem;
class S3UploadSession;

class S3FileHandle : public HTTPFileHandle {
	friend class S3FileSystem;

private:
	enum class UploadState : uint8_t { ACTIVE, ABORTING, ABORTED };

	class UploadClaim {
		friend class S3FileHandle;

	private:
		UploadClaim(S3FileHandle &handle, optional_ptr<S3UploadSession> session);

	public:
		UploadClaim(UploadClaim &&other) noexcept;
		UploadClaim(const UploadClaim &) = delete;
		UploadClaim &operator=(const UploadClaim &) = delete;
		~UploadClaim();

	public:
		explicit operator bool() const {
			return session != nullptr;
		}

		S3UploadSession &Get() {
			D_ASSERT(session);
			return *session;
		}

	private:
		reference<S3FileHandle> handle;
		optional_ptr<S3UploadSession> session;
	};

public:
	S3FileHandle(BaseFileSystem &fs, const OpenFileInfo &file, FileOpenFlags flags,
	             shared_ptr<HTTPRequestSession> request_session, const S3AuthParams &auth_params_p,
	             const S3UploadConfig &upload_config, optional<S3MultipartUploadPolicy> multipart_upload_policy);
	~S3FileHandle() override;

public:
	void Close() override;
	void Initialize(const OpenFileInfo &file, Context &context) override;
	void FinalizeUpload();
	void AbortUpload();

protected:
	shared_ptr<const HTTPRequestSnapshot> CreateRequestSnapshot(const HTTPFSParams &params) const override;
	HTTPReadConfig BuildReadConfig() const override;
	HTTPObjectVersion ReadObjectVersion(const HTTPHeaders &headers) const override;
	void InitializeFromCacheEntry(const HTTPMetadataCacheEntry &cache_entry) override;
	HTTPMetadataCacheEntry GetCacheEntry() const override;

private:
	void SetRegion(const string &region);
	UploadClaim ClaimUpload(bool write);
	void ReleaseUpload();

private:
	//! Immutable object selection; response metadata cannot replace an explicit version
	const HTTPObjectVersion requested_version;

	//! Upload lifetime and concurrent callers
	annotated_mutex upload_lock;
	unique_ptr<S3UploadSession> upload_session;
	UploadState upload_state DUCKDB_GUARDED_BY(upload_lock) = UploadState::ACTIVE;
	idx_t active_upload_calls DUCKDB_GUARDED_BY(upload_lock) = 0;
};

class S3FileSystem : public HTTPFileSystem {
public:
	explicit S3FileSystem(BufferManager &buffer_manager);

public:
	//! FileSystem overrides.
	string GetName() const override;
	string GetVersionTag(FileHandle &handle) override;
	bool CanHandleFile(const string &fpath) override;
	bool OnDiskFile(FileHandle &handle) override;
	void RemoveFile(Context &context, const string &filename) override;
	void RemoveFiles(Context &context, const vector<string> &filenames) override;
	void CopyFile(Context &context, const string &source, const string &target) override;
	void MoveFile(Context &context, const string &source, const string &target) override;
	bool IsSameFile(Context &context, const string &path, const string &other) override;
	void CreateDirectory(Context &context, const string &directory) override;
	bool CreateDirectoryExtended(Context &context, const string &directory,
	                             const CreateDirectoryOptions &options) override;
	void RemoveDirectory(Context &context, const string &directory) override;
	void FileSync(FileHandle &handle) override;
	void AbortFileWrite(FileHandle &handle) override;
	FileWriteMode GetWriteMode(FileHandle &) override;
	void Write(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override;
	void WriteHeld(FileHandle &handle, data_ptr_t buffer, idx_t nr_bytes, idx_t location, uint32_t crc32c,
	               unique_ptr<FileWriteHold> hold) override;

	FileExistence TryDirectoryExists(Context &context, const string &directory,
	                                 optional_ptr<ErrorData> error = nullptr) override;

	//! HTTP request overrides.
	HTTPRequestResult HeadRequest(FileHandle &handle, const string &s3_url, HTTPHeaders header_map) override;
	HTTPRequestResult GetRequest(FileHandle &handle, string url, HTTPHeaders header_map,
	                             const HTTPReadConfig &read_config, CachedFileDownload &download) override;
	HTTPRequestResult GetRangeRequest(FileHandle &handle, string s3_url, HTTPHeaders header_map,
	                                  const HTTPReadConfig &read_config, idx_t file_offset,
	                                  std::span<const FileReadTarget> targets) override;
	S3RequestResult PostRequest(HTTPRequestSession &session, S3RequestOperation operation, const string &s3_url,
	                            string &buffer_out, const_data_ptr_t buffer_in, idx_t buffer_in_len,
	                            const S3RequestQuery &query = S3RequestQuery(), HTTPHeaders extra_headers = {});
	S3RequestResult PutRequest(HTTPRequestSession &session, S3RequestOperation operation, const string &s3_url,
	                           std::span<const HTTPBodyPiece> body, const S3RequestQuery &query = S3RequestQuery(),
	                           HTTPHeaders extra_headers = {});
	S3RequestResult DeleteRequest(HTTPRequestSession &session, S3RequestOperation operation, const string &s3_url,
	                              const S3RequestQuery &query);
	unique_ptr<HTTPResponse> DeleteRequest(FileHandle &handle, const string &s3_url, HTTPHeaders header_map) override;
	HTTPException GetHTTPError(const HTTPRequestResult &result, RequestType request_type) override;

	//! Database services used by S3 requests and uploads.
	EncryptionUtil &GetEncryptionUtil();
	BufferManager &GetBufferManager();

protected:
	//! FileSystem extension points for S3 reads, open/list/glob.
	void ValidateResponseVersion(HTTPFileHandle &handle, const HTTPRequestTarget &target,
	                             const HTTPReadConfig &read_config, const HTTPResponse &response) override;
	bool ListFilesExtended(Context &context, const string &directory,
	                       const std::function<void(OpenFileInfo &info)> &callback,
	                       const ListFilesOptions &options) override;
	bool SupportsListFilesExtended() const override;
	unique_ptr<MultiFileList> GlobFilesExtended(Context &context, const string &path,
	                                            const FileGlobInput &input) override;
	bool SupportsGlobExtended() const override;
	unique_ptr<HTTPFileHandle> CreateHandle(const OpenFileInfo &file, FileOpenFlags flags, Context &context) override;

private:
	bool TryCopyObject(Context &context, const string &source, const string &target);
	void RemoveFiles(const vector<string> &paths, Context &context, const S3AuthResolveOptions &options);
	S3AuthParams ResolveDirectory(Context &context, const string &directory, const S3AuthResolveOptions &options,
	                              FileLookupInfo &info);
	bool ListDirectory(Context &context, const string &directory,
	                   const std::function<void(OpenFileInfo &file, const string &url)> &callback,
	                   const ListFilesOptions &options, const S3AuthResolveOptions &auth_options, bool markers);
	S3RequestResult RunS3BulkDeleteRequest(HTTPRequestSession &session, const string &secret_lookup_url,
	                                       const string &body, idx_t key_count, string &result);
	void WriteAt(FileHandle &handle, const_data_ptr_t data, idx_t size, idx_t location, uint32_t crc32c,
	             unique_ptr<FileWriteHold> hold);

	//! Database-owned buffer manager.
	BufferManager &buffer_manager;
};
} // namespace duckdb
