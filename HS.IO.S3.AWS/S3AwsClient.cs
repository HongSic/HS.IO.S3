using Amazon.S3;
using Amazon.S3.Model;
using System;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Threading;
using System.Threading.Tasks;

namespace HS.IO.S3
{
    /// <summary>
    /// AWSSDK 로 통신하는 <see cref="IS3Client"/>. IAM 역할 / SSO / 프로필 파일처럼 SDK 가 해 주는 인증이 필요할 때 쓴다.
    /// <code>new S3IOAdapter(new S3AwsClient(new AmazonS3Client(...)), "버킷")</code>
    /// </summary>
    public class S3AwsClient : IS3Client
    {
        public IAmazonS3 S3Client { get; private set; }
        /// <summary>Dispose 때 S3Client 도 닫을지 (기본 true).</summary>
        public bool DisposeClient { get; set; } = true;

        public S3AwsClient(IAmazonS3 S3Client)
        {
            if (S3Client == null) throw new ArgumentNullException(nameof(S3Client));
            this.S3Client = S3Client;
        }

        /// <summary>AWSSDK 4 는 시각을 UTC 로 준다 — 직접 구현과 같게 이 PC 의 시각으로.</summary>
        static DateTime? Local(DateTime? Time) => Time == null ? (DateTime?)null : Time.Value.ToLocalTime();
        static S3Exception Wrap(AmazonS3Exception ex) => new S3Exception(ex.StatusCode, ex.ErrorCode, ex.Message, ex) { ServerMessage = ex.Message };

        public async Task<S3ListResult> ListAsync(string Bucket, string Prefix, string Delimiter, int MaxKeys, string ContinuationToken, CancellationToken cancellationToken)
        {
            try
            {
                var request = new ListObjectsV2Request { BucketName = Bucket, Prefix = Prefix, Delimiter = Delimiter, ContinuationToken = ContinuationToken };
                if (MaxKeys > 0) request.MaxKeys = MaxKeys;
                var response = await S3Client.ListObjectsV2Async(request, cancellationToken).ConfigureAwait(false);

                // AWSSDK 4 는 빈 목록을 null 로 준다
                var result = new S3ListResult();
                if (response.S3Objects != null)
                    foreach (var obj in response.S3Objects)
                        result.Objects.Add(new S3ObjectInfo { Key = obj.Key, Length = obj.Size ?? 0, LastModified = Local(obj.LastModified), ETag = obj.ETag });
                if (response.CommonPrefixes != null) result.Prefixes.AddRange(response.CommonPrefixes);
                if (response.IsTruncated == true) result.NextToken = response.NextContinuationToken;
                return result;
            }
            catch (AmazonS3Exception ex) { throw Wrap(ex); }
        }

        public async Task<S3ObjectInfo> HeadAsync(string Bucket, string Key, CancellationToken cancellationToken)
        {
            try
            {
                var meta = await S3Client.GetObjectMetadataAsync(Bucket, Key, cancellationToken).ConfigureAwait(false);
                string type = meta.Headers.ContentType;
                if (type != null) type = type.Split(';')[0].Trim();
                return new S3ObjectInfo { Key = Key, Length = meta.ContentLength, LastModified = Local(meta.LastModified), ContentType = type, ETag = meta.ETag, VersionId = meta.VersionId };
            }
            catch (AmazonS3Exception ex)
            {
                if (ex.StatusCode == HttpStatusCode.NotFound) return null;
                throw Wrap(ex);
            }
        }

        public async Task<Stream> GetAsync(string Bucket, string Key, long Offset, long Count, CancellationToken cancellationToken)
        {
            try
            {
                var request = new GetObjectRequest { BucketName = Bucket, Key = Key };
                if (Count >= 0) request.ByteRange = new ByteRange(Math.Max(0, Offset), Offset + Count - 1);
                else if (Offset > 0) request.ByteRange = new ByteRange("bytes=" + Offset + "-");
                return new S3IOStream(await S3Client.GetObjectAsync(request, cancellationToken).ConfigureAwait(false));
            }
            catch (AmazonS3Exception ex)
            {
                if (ex.StatusCode == HttpStatusCode.RequestedRangeNotSatisfiable) return new MemoryStream(new byte[0], false); // 파일 끝 뒤
                throw Wrap(ex);
            }
        }

        public async Task PutAsync(string Bucket, string Key, Stream Data, long Length, string ContentType, CancellationToken cancellationToken)
        {
            try
            {
                var request = new PutObjectRequest { BucketName = Bucket, Key = Key, AutoCloseStream = false, AutoResetStreamPosition = false };
                if (Length == 0) request.ContentBody = string.Empty;
                else request.InputStream = Limit(Data, Length);
                if (!string.IsNullOrEmpty(ContentType)) request.ContentType = ContentType;
                await S3Client.PutObjectAsync(request, cancellationToken).ConfigureAwait(false);
            }
            catch (AmazonS3Exception ex) { throw Wrap(ex); }
        }

        /// <summary>지금 위치부터 Length 바이트가 스트림의 끝이 아니면 그 부분만 떼어 준다.</summary>
        static Stream Limit(Stream Data, long Length)
        {
            if (Data.CanSeek && Data.Length - Data.Position == Length) return Data;
            var buffer = new byte[Length];
            int total = 0;
            while (total < buffer.Length)
            {
                int n = Data.Read(buffer, total, buffer.Length - total);
                if (n <= 0) throw new EndOfStreamException();
                total += n;
            }
            return new MemoryStream(buffer, false);
        }

        public async Task DeleteAsync(string Bucket, string Key, CancellationToken cancellationToken)
        {
            try { await S3Client.DeleteObjectAsync(Bucket, Key, cancellationToken).ConfigureAwait(false); }
            catch (AmazonS3Exception ex) { throw Wrap(ex); }
        }

        public async Task CopyAsync(string Bucket, string Key, string DestinationBucket, string DestinationKey, CancellationToken cancellationToken)
        {
            try { await S3Client.CopyObjectAsync(Bucket, Key, DestinationBucket, DestinationKey, cancellationToken).ConfigureAwait(false); }
            catch (AmazonS3Exception ex) { throw Wrap(ex); }
        }

        public async Task<string> StartMultipartAsync(string Bucket, string Key, string ContentType, CancellationToken cancellationToken)
        {
            try
            {
                var request = new InitiateMultipartUploadRequest { BucketName = Bucket, Key = Key };
                if (!string.IsNullOrEmpty(ContentType)) request.ContentType = ContentType;
                return (await S3Client.InitiateMultipartUploadAsync(request, cancellationToken).ConfigureAwait(false)).UploadId;
            }
            catch (AmazonS3Exception ex) { throw Wrap(ex); }
        }

        public async Task<string> UploadPartAsync(string Bucket, string Key, string UploadId, int PartNumber, Stream Data, long Length, CancellationToken cancellationToken)
        {
            try
            {
                var response = await S3Client.UploadPartAsync(new UploadPartRequest
                {
                    BucketName = Bucket, Key = Key, UploadId = UploadId, PartNumber = PartNumber, InputStream = Limit(Data, Length), PartSize = Length,
                }, cancellationToken).ConfigureAwait(false);
                return response.ETag;
            }
            catch (AmazonS3Exception ex) { throw Wrap(ex); }
        }

        public async Task CompleteMultipartAsync(string Bucket, string Key, string UploadId, IList<string> ETags, CancellationToken cancellationToken)
        {
            try
            {
                var parts = new List<PartETag>(ETags.Count);
                for (int i = 0; i < ETags.Count; i++) parts.Add(new PartETag(i + 1, ETags[i]));
                await S3Client.CompleteMultipartUploadAsync(new CompleteMultipartUploadRequest { BucketName = Bucket, Key = Key, UploadId = UploadId, PartETags = parts }, cancellationToken).ConfigureAwait(false);
            }
            catch (AmazonS3Exception ex) { throw Wrap(ex); }
        }

        public async Task AbortMultipartAsync(string Bucket, string Key, string UploadId, CancellationToken cancellationToken)
        {
            try { await S3Client.AbortMultipartUploadAsync(Bucket, Key, UploadId, cancellationToken).ConfigureAwait(false); }
            catch (AmazonS3Exception ex) { throw Wrap(ex); }
        }

        public async Task<string> CopyPartAsync(string Bucket, string Key, long Offset, long Count, string DestinationBucket, string DestinationKey, string UploadId, int PartNumber, CancellationToken cancellationToken)
        {
            try
            {
                var response = await S3Client.CopyPartAsync(new CopyPartRequest
                {
                    SourceBucket = Bucket, SourceKey = Key, DestinationBucket = DestinationBucket, DestinationKey = DestinationKey,
                    UploadId = UploadId, PartNumber = PartNumber, FirstByte = Offset, LastByte = Offset + Count - 1,
                }, cancellationToken).ConfigureAwait(false);
                return response.ETag;
            }
            catch (AmazonS3Exception ex) { throw Wrap(ex); }
        }

        public async Task<List<S3DeleteError>> DeleteManyAsync(string Bucket, IList<string> Keys, CancellationToken cancellationToken)
        {
            var errors = new List<S3DeleteError>();
            if (Keys == null || Keys.Count == 0) return errors;
            var request = new DeleteObjectsRequest { BucketName = Bucket, Quiet = true, Objects = new List<KeyVersion>(Keys.Count) };
            for (int i = 0; i < Keys.Count; i++) request.Objects.Add(new KeyVersion { Key = Keys[i] });

            List<DeleteError> failed;
            try { failed = (await S3Client.DeleteObjectsAsync(request, cancellationToken).ConfigureAwait(false)).DeleteErrors; }
            catch (DeleteObjectsException ex) { failed = ex.Response == null ? null : ex.Response.DeleteErrors; if (failed == null || failed.Count == 0) throw Wrap(ex); } // 일부를 못 지우면 SDK 는 예외로 알린다
            catch (AmazonS3Exception ex) { throw Wrap(ex); }

            if (failed != null)
                foreach (var e in failed) errors.Add(new S3DeleteError { Key = e.Key, Code = e.Code, Message = e.Message });
            return errors;
        }

        public void Dispose() { if (DisposeClient) S3Client?.Dispose(); }
    }
}
