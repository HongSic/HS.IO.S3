using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Net;
using System.Net.Http;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using System.Xml.Linq;

namespace HS.IO.S3
{
    /// <summary>
    /// S3 REST API 를 직접 부르는 구현 (AWS 서명 버전 4, 외부 패키지 없음).
    /// AWS S3 와 S3 호환 저장소 (MinIO, Cloudflare R2, 네이버 클라우드 ...) 에 쓴다.
    /// 인증은 액세스 키 / 비밀 키 (+ 세션 토큰) 만 — IAM 역할 / SSO / 프로필 파일은 HS.IO.S3.AWS 의 S3AwsClient 를 쓴다.
    /// </summary>
    public class S3HttpClient : IS3Client
    {
        const string EmptyHash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

        readonly HttpClient Http;
        readonly bool OwnHttp;
        readonly Uri Endpoint;

        public S3Options Options { get; private set; }

        /// <param name="Http">쓸 HttpClient (null 이면 새로 만들고 Dispose 때 닫는다).</param>
        public S3HttpClient(S3Options Options, HttpClient Http = null)
        {
            if (Options == null) throw new ArgumentNullException(nameof(Options));
            if (string.IsNullOrEmpty(Options.AccessKey) || string.IsNullOrEmpty(Options.SecretKey)) throw new ArgumentException("AccessKey / SecretKey 가 필요합니다.");
            this.Options = Options;
            Endpoint = new Uri(string.IsNullOrEmpty(Options.Endpoint) ? "https://s3." + Options.Region + ".amazonaws.com" : Options.Endpoint);
            OwnHttp = Http == null;
            this.Http = Http ?? new HttpClient { Timeout = Options.Timeout };
        }

        public S3HttpClient(string AccessKey, string SecretKey, string Region = "us-east-1", string Endpoint = null)
            : this(new S3Options { AccessKey = AccessKey, SecretKey = SecretKey, Region = Region, Endpoint = Endpoint }) { }

        #region 요청 만들기 / 서명
        bool PathStyle(string Bucket)
        {
            if (Options.PathStyle != null) return Options.PathStyle.Value;
            return !string.IsNullOrEmpty(Options.Endpoint) || Bucket.IndexOf('.') >= 0;
        }

        /// <summary>RFC 3986 방식 (A-Z a-z 0-9 - _ . ~ 만 그대로). 경로면 "/" 도 그대로.</summary>
        internal static string UriEncode(string Value, bool IsPath)
        {
            if (string.IsNullOrEmpty(Value)) return "";
            var sb = new StringBuilder(Value.Length + 16);
            foreach (byte b in Encoding.UTF8.GetBytes(Value))
            {
                char c = (char)b;
                if ((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == '~' || (IsPath && c == '/')) sb.Append(c);
                else sb.Append('%').Append(b.ToString("X2"));
            }
            return sb.ToString();
        }
        static string Hex(byte[] Data)
        {
            var sb = new StringBuilder(Data.Length * 2);
            for (int i = 0; i < Data.Length; i++) sb.Append(Data[i].ToString("x2"));
            return sb.ToString();
        }
        static byte[] Hmac(byte[] Key, string Data) { using (var h = new HMACSHA256(Key)) return h.ComputeHash(Encoding.UTF8.GetBytes(Data)); }
        static string Sha256(byte[] Data) { using (var h = SHA256.Create()) return Hex(h.ComputeHash(Data)); }

        /// <summary>Data 의 지금 위치부터 Length 바이트의 SHA-256 (위치는 되돌려 놓는다).</summary>
        static string Sha256(Stream Data, long Length)
        {
            if (!Data.CanSeek) throw new NotSupportedException("Seek 되는 스트림이어야 합니다.");
            long start = Data.Position;
            using (var h = SHA256.Create())
            {
                var buffer = new byte[81920];
                long left = Length;
                while (left > 0)
                {
                    int n = Data.Read(buffer, 0, (int)Math.Min(buffer.Length, left));
                    if (n <= 0) throw new EndOfStreamException();
                    h.TransformBlock(buffer, 0, n, null, 0);
                    left -= n;
                }
                h.TransformFinalBlock(buffer, 0, 0);
                Data.Position = start;
                return Hex(h.Hash);
            }
        }

        /// <summary>서명한 요청을 만든다.</summary>
        /// <param name="Query">질의 (이름 → 값, 값 없는 것은 "").</param>
        /// <param name="AmzHeaders">x-amz-* 머리글 (소문자 이름).</param>
        HttpRequestMessage Build(HttpMethod Method, string Bucket, string Key, SortedDictionary<string, string> Query, SortedDictionary<string, string> AmzHeaders, string PayloadHash)
        {
            bool pathStyle = PathStyle(Bucket);
            string host = pathStyle ? Endpoint.Host : Bucket + "." + Endpoint.Host;
            if (!Endpoint.IsDefaultPort) host += ":" + Endpoint.Port.ToString(CultureInfo.InvariantCulture);

            string basePath = Endpoint.AbsolutePath.TrimEnd('/');
            string path = basePath + (pathStyle ? "/" + UriEncode(Bucket, false) : "") + "/" + UriEncode(Key, true);

            var query = new StringBuilder();
            if (Query != null)
            {
                foreach (var pair in Query)
                {
                    if (query.Length > 0) query.Append('&');
                    query.Append(UriEncode(pair.Key, false)).Append('=').Append(UriEncode(pair.Value, false));
                }
            }

            var now = DateTime.UtcNow;
            string amzDate = now.ToString("yyyyMMdd'T'HHmmss'Z'", CultureInfo.InvariantCulture);
            string date = now.ToString("yyyyMMdd", CultureInfo.InvariantCulture);

            // 서명할 머리글: host + 모든 x-amz-* (이름순)
            var headers = new SortedDictionary<string, string>(StringComparer.Ordinal);
            if (AmzHeaders != null) foreach (var pair in AmzHeaders) headers[pair.Key] = pair.Value;
            headers["host"] = host;
            headers["x-amz-content-sha256"] = PayloadHash;
            headers["x-amz-date"] = amzDate;
            if (!string.IsNullOrEmpty(Options.SessionToken)) headers["x-amz-security-token"] = Options.SessionToken;

            var canonicalHeaders = new StringBuilder();
            var signedHeaders = new StringBuilder();
            foreach (var pair in headers)
            {
                canonicalHeaders.Append(pair.Key).Append(':').Append(pair.Value.Trim()).Append('\n');
                if (signedHeaders.Length > 0) signedHeaders.Append(';');
                signedHeaders.Append(pair.Key);
            }

            string canonicalRequest = Method.Method + "\n" + path + "\n" + query + "\n" + canonicalHeaders + "\n" + signedHeaders + "\n" + PayloadHash;
            string scope = date + "/" + Options.Region + "/s3/aws4_request";
            string stringToSign = "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" + Sha256(Encoding.UTF8.GetBytes(canonicalRequest));

            byte[] key = Hmac(Encoding.UTF8.GetBytes("AWS4" + Options.SecretKey), date);
            key = Hmac(key, Options.Region);
            key = Hmac(key, "s3");
            key = Hmac(key, "aws4_request");
            string signature = Hex(Hmac(key, stringToSign));

            var uri = new Uri(Endpoint.Scheme + "://" + host + path + (query.Length > 0 ? "?" + query : ""));
            var request = new HttpRequestMessage(Method, uri);
            foreach (var pair in headers)
                if (pair.Key != "host") request.Headers.TryAddWithoutValidation(pair.Key, pair.Value);
            request.Headers.Host = host;
            request.Headers.TryAddWithoutValidation("Authorization",
                "AWS4-HMAC-SHA256 Credential=" + Options.AccessKey + "/" + scope + ", SignedHeaders=" + signedHeaders + ", Signature=" + signature);
            return request;
        }

        static SortedDictionary<string, string> Dict(params string[] Pairs)
        {
            var dict = new SortedDictionary<string, string>(StringComparer.Ordinal);
            for (int i = 0; i + 1 < Pairs.Length; i += 2)
                if (Pairs[i + 1] != null) dict[Pairs[i]] = Pairs[i + 1];
            return dict;
        }

        /// <summary>오류 응답 → 예외 (응답은 닫는다).</summary>
        static async Task<S3Exception> ErrorAsync(HttpResponseMessage Response)
        {
            string code = null, message = null;
            try
            {
                string body = Response.Content == null ? null : await Response.Content.ReadAsStringAsync().ConfigureAwait(false);
                if (!string.IsNullOrEmpty(body))
                {
                    var root = XDocument.Parse(body).Root;
                    code = Child(root, "Code");
                    message = Child(root, "Message");
                }
            }
            catch { /* 본문이 XML 이 아님 (HEAD 등) */ }
            var status = Response.StatusCode;
            Response.Dispose();
            return new S3Exception(status, code, string.Format("S3 {0} ({1}): {2}", (int)status, code ?? status.ToString(), message ?? status.ToString())) { ServerMessage = message };
        }

        async Task<HttpResponseMessage> SendAsync(HttpRequestMessage Request, bool HeadersOnly, CancellationToken cancellationToken)
        {
            using (Request)
                return await Http.SendAsync(Request, HeadersOnly ? HttpCompletionOption.ResponseHeadersRead : HttpCompletionOption.ResponseContentRead, cancellationToken).ConfigureAwait(false);
        }

        /// <summary>이름 공간을 무시하고 자식 요소의 값.</summary>
        static string Child(XElement Parent, string Name)
        {
            if (Parent == null) return null;
            foreach (var e in Parent.Elements())
                if (e.Name.LocalName == Name) return e.Value;
            return null;
        }
        static string Header(HttpResponseMessage Response, string Name)
        {
            IEnumerable<string> values;
            if (Response.Headers.TryGetValues(Name, out values) || (Response.Content != null && Response.Content.Headers.TryGetValues(Name, out values)))
                foreach (var v in values) return v;
            return null;
        }
        #endregion

        public async Task<S3ListResult> ListAsync(string Bucket, string Prefix, string Delimiter, int MaxKeys, string ContinuationToken, CancellationToken cancellationToken)
        {
            var query = Dict("list-type", "2",
                "prefix", string.IsNullOrEmpty(Prefix) ? null : Prefix,
                "delimiter", string.IsNullOrEmpty(Delimiter) ? null : Delimiter,
                "max-keys", MaxKeys > 0 ? MaxKeys.ToString(CultureInfo.InvariantCulture) : null,
                "continuation-token", ContinuationToken);
            using (var response = await SendAsync(Build(HttpMethod.Get, Bucket, "", query, null, EmptyHash), false, cancellationToken).ConfigureAwait(false))
            {
                if (!response.IsSuccessStatusCode) throw await ErrorAsync(response).ConfigureAwait(false);
                var root = XDocument.Parse(await response.Content.ReadAsStringAsync().ConfigureAwait(false)).Root;
                var result = new S3ListResult();
                foreach (var e in root.Elements())
                {
                    if (e.Name.LocalName == "Contents")
                    {
                        var info = new S3ObjectInfo { Key = Child(e, "Key"), ETag = Child(e, "ETag") };
                        long size;
                        if (long.TryParse(Child(e, "Size"), NumberStyles.Integer, CultureInfo.InvariantCulture, out size)) info.Length = size;
                        DateTime time;
                        if (DateTime.TryParse(Child(e, "LastModified"), CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out time)) info.LastModified = time.ToLocalTime();
                        result.Objects.Add(info);
                    }
                    else if (e.Name.LocalName == "CommonPrefixes")
                    {
                        string prefix = Child(e, "Prefix");
                        if (prefix != null) result.Prefixes.Add(prefix);
                    }
                }
                if (string.Equals(Child(root, "IsTruncated"), "true", StringComparison.OrdinalIgnoreCase)) result.NextToken = Child(root, "NextContinuationToken");
                return result;
            }
        }

        public async Task<S3ObjectInfo> HeadAsync(string Bucket, string Key, CancellationToken cancellationToken)
        {
            using (var response = await SendAsync(Build(HttpMethod.Head, Bucket, Key, null, null, EmptyHash), true, cancellationToken).ConfigureAwait(false))
            {
                if (response.StatusCode == HttpStatusCode.NotFound) return null;
                if (!response.IsSuccessStatusCode) throw await ErrorAsync(response).ConfigureAwait(false);
                var info = new S3ObjectInfo { Key = Key, ETag = Header(response, "ETag"), VersionId = Header(response, "x-amz-version-id") };
                if (response.Content != null)
                {
                    info.Length = response.Content.Headers.ContentLength ?? 0;
                    if (response.Content.Headers.LastModified != null) info.LastModified = response.Content.Headers.LastModified.Value.LocalDateTime;
                    if (response.Content.Headers.ContentType != null) info.ContentType = response.Content.Headers.ContentType.MediaType;
                }
                return info;
            }
        }

        public async Task<Stream> GetAsync(string Bucket, string Key, long Offset, long Count, CancellationToken cancellationToken)
        {
            var request = Build(HttpMethod.Get, Bucket, Key, null, null, EmptyHash);
            if (Offset > 0 || Count >= 0)
                request.Headers.TryAddWithoutValidation("Range", "bytes=" + Math.Max(0, Offset).ToString(CultureInfo.InvariantCulture) + "-" + (Count >= 0 ? (Offset + Count - 1).ToString(CultureInfo.InvariantCulture) : ""));
            var response = await SendAsync(request, true, cancellationToken).ConfigureAwait(false);
            if (response.StatusCode == HttpStatusCode.RequestedRangeNotSatisfiable) { response.Dispose(); return new MemoryStream(new byte[0], false); } // 파일 끝 뒤
            if (!response.IsSuccessStatusCode) throw await ErrorAsync(response).ConfigureAwait(false);
            try { return new S3ResponseStream(response, await response.Content.ReadAsStreamAsync().ConfigureAwait(false)); }
            catch { response.Dispose(); throw; }
        }

        public async Task PutAsync(string Bucket, string Key, Stream Data, long Length, string ContentType, CancellationToken cancellationToken)
        {
            var request = Build(HttpMethod.Put, Bucket, Key, null, null, Length == 0 ? EmptyHash : Sha256(Data, Length));
            request.Content = new S3StreamContent(Data, Length, ContentType);
            using (var response = await SendAsync(request, false, cancellationToken).ConfigureAwait(false))
                if (!response.IsSuccessStatusCode) throw await ErrorAsync(response).ConfigureAwait(false);
        }

        public async Task DeleteAsync(string Bucket, string Key, CancellationToken cancellationToken)
        {
            using (var response = await SendAsync(Build(HttpMethod.Delete, Bucket, Key, null, null, EmptyHash), false, cancellationToken).ConfigureAwait(false))
                if (!response.IsSuccessStatusCode && response.StatusCode != HttpStatusCode.NotFound) throw await ErrorAsync(response).ConfigureAwait(false);
        }

        public async Task CopyAsync(string Bucket, string Key, string DestinationBucket, string DestinationKey, CancellationToken cancellationToken)
        {
            var headers = Dict("x-amz-copy-source", "/" + UriEncode(Bucket, false) + "/" + UriEncode(Key, true));
            using (var response = await SendAsync(Build(HttpMethod.Put, DestinationBucket, DestinationKey, null, headers, EmptyHash), false, cancellationToken).ConfigureAwait(false))
            {
                if (!response.IsSuccessStatusCode) throw await ErrorAsync(response).ConfigureAwait(false);
                await ThrowIfErrorBodyAsync(response).ConfigureAwait(false);
            }
        }

        /// <summary>복사 / 나눠 올리기 끝은 200 으로 답하고 본문에 오류를 줄 수 있다.</summary>
        static async Task ThrowIfErrorBodyAsync(HttpResponseMessage Response)
        {
            string body = await Response.Content.ReadAsStringAsync().ConfigureAwait(false);
            if (string.IsNullOrEmpty(body)) return;
            XElement root;
            try { root = XDocument.Parse(body).Root; } catch { return; }
            if (root != null && root.Name.LocalName == "Error")
                throw new S3Exception(Response.StatusCode, Child(root, "Code"), "S3: " + (Child(root, "Message") ?? Child(root, "Code"))) { ServerMessage = Child(root, "Message") };
        }

        public async Task<List<S3DeleteError>> DeleteManyAsync(string Bucket, IList<string> Keys, CancellationToken cancellationToken)
        {
            var errors = new List<S3DeleteError>();
            if (Keys == null || Keys.Count == 0) return errors;
            if (Keys.Count > 1000) throw new ArgumentException("한 번에 1000개까지 지울 수 있습니다.", nameof(Keys));

            // Quiet: 지우지 못한 것만 답에 온다
            var delete = new XElement("Delete", new XElement("Quiet", "true"));
            for (int i = 0; i < Keys.Count; i++) delete.Add(new XElement("Object", new XElement("Key", Keys[i])));
            byte[] body = Encoding.UTF8.GetBytes(delete.ToString(SaveOptions.DisableFormatting));

            var request = Build(HttpMethod.Post, Bucket, "", Dict("delete", ""), null, Sha256(body));
            request.Content = new ByteArrayContent(body);
            request.Content.Headers.TryAddWithoutValidation("Content-Type", "application/xml");
            using (var md5 = MD5.Create()) request.Content.Headers.ContentMD5 = md5.ComputeHash(body); // 이 요청은 Content-MD5 가 꼭 있어야 한다
            using (var response = await SendAsync(request, false, cancellationToken).ConfigureAwait(false))
            {
                if (!response.IsSuccessStatusCode) throw await ErrorAsync(response).ConfigureAwait(false);
                string text = await response.Content.ReadAsStringAsync().ConfigureAwait(false);
                if (string.IsNullOrEmpty(text)) return errors;
                var root = XDocument.Parse(text).Root;
                if (root.Name.LocalName == "Error") throw new S3Exception(response.StatusCode, Child(root, "Code"), "S3: " + (Child(root, "Message") ?? Child(root, "Code"))) { ServerMessage = Child(root, "Message") };
                foreach (var e in root.Elements())
                    if (e.Name.LocalName == "Error") errors.Add(new S3DeleteError { Key = Child(e, "Key"), Code = Child(e, "Code"), Message = Child(e, "Message") });
                return errors;
            }
        }

        #region 나눠 올리기
        public async Task<string> StartMultipartAsync(string Bucket, string Key, string ContentType, CancellationToken cancellationToken)
        {
            var request = Build(HttpMethod.Post, Bucket, Key, Dict("uploads", ""), null, EmptyHash);
            request.Content = new ByteArrayContent(new byte[0]);
            if (!string.IsNullOrEmpty(ContentType)) request.Content.Headers.TryAddWithoutValidation("Content-Type", ContentType);
            using (var response = await SendAsync(request, false, cancellationToken).ConfigureAwait(false))
            {
                if (!response.IsSuccessStatusCode) throw await ErrorAsync(response).ConfigureAwait(false);
                string id = Child(XDocument.Parse(await response.Content.ReadAsStringAsync().ConfigureAwait(false)).Root, "UploadId");
                if (string.IsNullOrEmpty(id)) throw new S3Exception(response.StatusCode, null, "S3: UploadId 가 없습니다.");
                return id;
            }
        }

        public async Task<string> UploadPartAsync(string Bucket, string Key, string UploadId, int PartNumber, Stream Data, long Length, CancellationToken cancellationToken)
        {
            var query = Dict("partNumber", PartNumber.ToString(CultureInfo.InvariantCulture), "uploadId", UploadId);
            var request = Build(HttpMethod.Put, Bucket, Key, query, null, Length == 0 ? EmptyHash : Sha256(Data, Length));
            request.Content = new S3StreamContent(Data, Length, null);
            using (var response = await SendAsync(request, false, cancellationToken).ConfigureAwait(false))
            {
                if (!response.IsSuccessStatusCode) throw await ErrorAsync(response).ConfigureAwait(false);
                return Header(response, "ETag");
            }
        }

        public async Task<string> CopyPartAsync(string Bucket, string Key, long Offset, long Count, string DestinationBucket, string DestinationKey, string UploadId, int PartNumber, CancellationToken cancellationToken)
        {
            var query = Dict("partNumber", PartNumber.ToString(CultureInfo.InvariantCulture), "uploadId", UploadId);
            var headers = Dict("x-amz-copy-source", "/" + UriEncode(Bucket, false) + "/" + UriEncode(Key, true),
                "x-amz-copy-source-range", "bytes=" + Offset.ToString(CultureInfo.InvariantCulture) + "-" + (Offset + Count - 1).ToString(CultureInfo.InvariantCulture));
            using (var response = await SendAsync(Build(HttpMethod.Put, DestinationBucket, DestinationKey, query, headers, EmptyHash), false, cancellationToken).ConfigureAwait(false))
            {
                if (!response.IsSuccessStatusCode) throw await ErrorAsync(response).ConfigureAwait(false);
                // 200 으로 답하고 본문에 오류를 줄 수 있다
                var root = XDocument.Parse(await response.Content.ReadAsStringAsync().ConfigureAwait(false)).Root;
                if (root.Name.LocalName == "Error") throw new S3Exception(response.StatusCode, Child(root, "Code"), "S3: " + (Child(root, "Message") ?? Child(root, "Code"))) { ServerMessage = Child(root, "Message") };
                string etag = Child(root, "ETag");
                if (string.IsNullOrEmpty(etag)) throw new S3Exception(response.StatusCode, null, "S3: 복사한 조각의 ETag 가 없습니다.");
                return etag;
            }
        }

        public async Task CompleteMultipartAsync(string Bucket, string Key, string UploadId, IList<string> ETags, CancellationToken cancellationToken)
        {
            var xml = new StringBuilder("<CompleteMultipartUpload>");
            for (int i = 0; i < ETags.Count; i++)
                xml.Append("<Part><PartNumber>").Append((i + 1).ToString(CultureInfo.InvariantCulture)).Append("</PartNumber><ETag>").Append(WebUtility.HtmlEncode(ETags[i])).Append("</ETag></Part>");
            xml.Append("</CompleteMultipartUpload>");
            byte[] body = Encoding.UTF8.GetBytes(xml.ToString());

            var request = Build(HttpMethod.Post, Bucket, Key, Dict("uploadId", UploadId), null, Sha256(body));
            request.Content = new ByteArrayContent(body);
            request.Content.Headers.TryAddWithoutValidation("Content-Type", "application/xml");
            using (var response = await SendAsync(request, false, cancellationToken).ConfigureAwait(false))
            {
                if (!response.IsSuccessStatusCode) throw await ErrorAsync(response).ConfigureAwait(false);
                await ThrowIfErrorBodyAsync(response).ConfigureAwait(false);
            }
        }

        public async Task AbortMultipartAsync(string Bucket, string Key, string UploadId, CancellationToken cancellationToken)
        {
            using (var response = await SendAsync(Build(HttpMethod.Delete, Bucket, Key, Dict("uploadId", UploadId), null, EmptyHash), false, cancellationToken).ConfigureAwait(false))
                if (!response.IsSuccessStatusCode && response.StatusCode != HttpStatusCode.NotFound) throw await ErrorAsync(response).ConfigureAwait(false);
        }
        #endregion

        public void Dispose() { if (OwnHttp) Http.Dispose(); }

        /// <summary>스트림의 지금 위치부터 정해진 길이만 보내는 본문 (스트림은 닫지 않는다).</summary>
        sealed class S3StreamContent : HttpContent
        {
            readonly Stream Data;
            readonly long Length;
            readonly long Start;
            public S3StreamContent(Stream Data, long Length, string ContentType)
            {
                this.Data = Data;
                this.Length = Length;
                Start = Data.CanSeek ? Data.Position : -1;
                Headers.TryAddWithoutValidation("Content-Type", string.IsNullOrEmpty(ContentType) ? "application/octet-stream" : ContentType);
            }
            protected override async Task SerializeToStreamAsync(Stream stream, TransportContext context)
            {
                if (Start >= 0 && Data.Position != Start) Data.Position = Start; // 다시 보내는 경우
                var buffer = new byte[81920];
                long left = Length;
                while (left > 0)
                {
                    int n = await Data.ReadAsync(buffer, 0, (int)Math.Min(buffer.Length, left)).ConfigureAwait(false);
                    if (n <= 0) throw new EndOfStreamException();
                    await stream.WriteAsync(buffer, 0, n).ConfigureAwait(false);
                    left -= n;
                }
            }
            protected override bool TryComputeLength(out long length) { length = Length; return true; }
        }
    }

    /// <summary>응답 본문 스트림 (닫으면 응답도 닫는다). 읽기 전용, Seek 안 됨.</summary>
    public class S3ResponseStream : Stream
    {
        readonly HttpResponseMessage Response;
        readonly Stream BaseStream;
        readonly long _Length;
        long _Position;

        internal S3ResponseStream(HttpResponseMessage Response, Stream BaseStream)
        {
            this.Response = Response;
            this.BaseStream = BaseStream;
            _Length = Response.Content.Headers.ContentLength ?? -1;
        }

        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        /// <summary>받을 바이트 수 (서버가 안 알려 주면 NotSupportedException).</summary>
        public override long Length { get { if (_Length < 0) throw new NotSupportedException(); return _Length; } }
        public override long Position { get { return _Position; } set { throw new NotSupportedException(); } }

        public override int Read(byte[] buffer, int offset, int count) { int n = BaseStream.Read(buffer, offset, count); _Position += n; return n; }
        public override async Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
        {
            int n = await BaseStream.ReadAsync(buffer, offset, count, cancellationToken).ConfigureAwait(false);
            _Position += n;
            return n;
        }
        public override void Flush() { }
        public override long Seek(long offset, SeekOrigin origin) { throw new NotSupportedException(); }
        public override void SetLength(long value) { throw new NotSupportedException(); }
        public override void Write(byte[] buffer, int offset, int count) { throw new NotSupportedException(); }

        protected override void Dispose(bool disposing)
        {
            if (disposing) { BaseStream.Dispose(); Response.Dispose(); }
            base.Dispose(disposing);
        }
    }
}
