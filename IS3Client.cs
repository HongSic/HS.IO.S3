using System;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Threading;
using System.Threading.Tasks;

namespace HS.IO.S3
{
    /// <summary>
    /// S3 와 통신하는 부분만 뺀 것. <see cref="S3IOAdapter"/> 는 이것만 쓴다.
    /// 구현: <see cref="S3HttpClient"/> (직접 구현, 외부 패키지 없음, 호환 저장소 됨) / HS.IO.S3.AWS 의 S3AwsClient (AWSSDK).
    /// </summary>
    public interface IS3Client : IDisposable
    {
        /// <summary>객체 목록 (ListObjectsV2). Delimiter 를 주면 그 글자로 묶은 접두어가 Prefixes 에 온다.</summary>
        Task<S3ListResult> ListAsync(string Bucket, string Prefix, string Delimiter, int MaxKeys, string ContinuationToken, CancellationToken cancellationToken);
        /// <summary>객체 정보. 없으면 null.</summary>
        Task<S3ObjectInfo> HeadAsync(string Bucket, string Key, CancellationToken cancellationToken);
        /// <summary>객체 읽기. Offset 부터 Count 바이트 (Count 가 0 보다 작으면 끝까지). 닫는 것은 받은 쪽.</summary>
        Task<Stream> GetAsync(string Bucket, string Key, long Offset, long Count, CancellationToken cancellationToken);
        /// <summary>객체 쓰기 (한 번에). Data 의 지금 위치부터 Length 바이트 — Data 는 Seek 되어야 하고, 닫지 않는다.</summary>
        Task PutAsync(string Bucket, string Key, Stream Data, long Length, string ContentType, CancellationToken cancellationToken);
        Task DeleteAsync(string Bucket, string Key, CancellationToken cancellationToken);
        /// <summary>서버 안에서 복사 (5GB 까지).</summary>
        Task CopyAsync(string Bucket, string Key, string DestinationBucket, string DestinationKey, CancellationToken cancellationToken);

        /// <summary>나눠 올리기 시작 → UploadId.</summary>
        Task<string> StartMultipartAsync(string Bucket, string Key, string ContentType, CancellationToken cancellationToken);
        /// <summary>조각 하나 (번호는 1 부터, 마지막 말고는 5MB 이상) → ETag. Data 는 Seek 되어야 한다.</summary>
        Task<string> UploadPartAsync(string Bucket, string Key, string UploadId, int PartNumber, Stream Data, long Length, CancellationToken cancellationToken);
        /// <summary>나눠 올리기 끝 (ETags 는 조각 번호 순서).</summary>
        Task CompleteMultipartAsync(string Bucket, string Key, string UploadId, IList<string> ETags, CancellationToken cancellationToken);
        Task AbortMultipartAsync(string Bucket, string Key, string UploadId, CancellationToken cancellationToken);
        /// <summary>
        /// 나눠 올리기의 조각 하나를 서버 안에 있는 객체의 한 부분 (Offset 부터 Count 바이트) 으로 채운다 → ETag.
        /// 5GB 넘는 객체를 서버 안에서 복사할 때 쓴다.
        /// </summary>
        Task<string> CopyPartAsync(string Bucket, string Key, long Offset, long Count, string DestinationBucket, string DestinationKey, string UploadId, int PartNumber, CancellationToken cancellationToken);

        /// <summary>여러 객체를 한 번에 지운다 (1000개까지). 지우지 못한 것만 돌려준다 (다 지웠으면 빈 목록).</summary>
        Task<List<S3DeleteError>> DeleteManyAsync(string Bucket, IList<string> Keys, CancellationToken cancellationToken);
    }

    /// <summary><see cref="IS3Client.DeleteManyAsync"/> 에서 지우지 못한 객체 하나.</summary>
    public class S3DeleteError
    {
        public string Key { get; set; }
        public string Code { get; set; }
        public string Message { get; set; }
    }

    public class S3ObjectInfo
    {
        public string Key { get; set; }
        public long Length { get; set; }
        public DateTime? LastModified { get; set; }
        /// <summary>목록에서는 null (HEAD 로만 알 수 있음).</summary>
        public string ContentType { get; set; }
        public string ETag { get; set; }
        public string VersionId { get; set; }
    }

    public class S3ListResult
    {
        public List<S3ObjectInfo> Objects { get; } = new List<S3ObjectInfo>();
        /// <summary>Delimiter 로 묶인 접두어 ("폴더").</summary>
        public List<string> Prefixes { get; } = new List<string>();
        /// <summary>더 있으면 다음 호출에 넘길 값, 끝이면 null.</summary>
        public string NextToken { get; set; }
    }

    /// <summary>S3 가 돌려준 오류.</summary>
    public class S3Exception : IOException
    {
        public S3Exception(HttpStatusCode StatusCode, string Code, string Message, Exception Inner = null) : base(Message, Inner)
        {
            this.StatusCode = StatusCode;
            this.Code = Code;
        }
        public HttpStatusCode StatusCode { get; private set; }
        /// <summary>S3 오류 코드 (NoSuchKey, AccessDenied ...). 모르면 null.</summary>
        public string Code { get; private set; }
        /// <summary>서버가 준 글 그대로 (상태 / 코드를 붙이지 않은 것). 모르면 null.</summary>
        public string ServerMessage { get; set; }
    }

    /// <summary>여러 객체를 지우다가 일부를 지우지 못함.</summary>
    public class S3DeleteException : S3Exception
    {
        public S3DeleteException(IList<S3DeleteError> Errors)
            : base(HttpStatusCode.OK, Errors[0].Code, string.Format("S3: {0} 개를 지우지 못했습니다 — {1} ({2})", Errors.Count, Errors[0].Key, Errors[0].Message ?? Errors[0].Code))
        {
            this.Errors = Errors;
            ServerMessage = Errors[0].Message;
        }
        public IList<S3DeleteError> Errors { get; private set; }
    }
}
