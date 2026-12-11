using HS.Utils.Text;
using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;

namespace HS.IO.S3
{
    /// <summary>
    /// S3 버킷 하나. 폴더는 "/" 로 끝나는 키 (표시 객체) 또는 그 아래 객체가 있는 접두어.
    /// 읽기와 쓰기를 한 스트림에서 할 수 없어서 <see cref="Open"/> 은 읽기 전용이다.
    /// 통신은 <see cref="IS3Client"/> 가 한다 (직접 구현 <see cref="S3HttpClient"/> / HS.IO.S3.AWS 의 S3AwsClient).
    /// </summary>
    public class S3IOAdapter : IOAdapter
    {
        public override char SeparatorChar => '/';
        public override bool CanRead => true;
        public override bool CanWrite => true;
        /// <summary>S3 는 이어 쓰기가 없다 (객체를 통째로 다시 올려야 함).</summary>
        public override bool CanAppend => false;
        public override bool CanChangeTimestamp => false;
        public override bool CanOpenReadWrite => false;

        public IS3Client Client { get; private set; }
        public string Bucket { get; private set; }
        /// <summary>Dispose 때 Client 도 닫을지 (기본 true).</summary>
        public bool DisposeClient { get; set; } = true;

        /// <summary>이 크기 (바이트) 를 넘으면 나눠 올린다. 기본 64MB.</summary>
        public long MultipartThreshold { get; set; } = 64L * 1024 * 1024;
        /// <summary>나눠 올릴 때 조각 크기 (바이트, 5MB 이상). 기본 16MB — 조각은 메모리에 담는다.</summary>
        public int PartSize { get; set; } = 16 * 1024 * 1024;
        /// <summary>한 번에 복사할 수 있는 가장 큰 크기 (바이트). 이보다 크면 조각 복사. 기본 5GB (S3 의 한도).</summary>
        public long MaxSingleCopy { get; set; } = 5L * 1024 * 1024 * 1024;
        /// <summary>조각 복사의 조각 크기 (바이트, 5MB ~ 5GB). 기본 512MB.</summary>
        public long CopyPartSize { get; set; } = 512L * 1024 * 1024;

        public S3IOAdapter(IS3Client Client, string Bucket)
        {
            if (Client == null) throw new ArgumentNullException(nameof(Client));
            this.Client = Client;
            this.Bucket = Bucket;
        }
        /// <summary>직접 구현 (<see cref="S3HttpClient"/>) 으로 연결.</summary>
        public S3IOAdapter(S3Options Options, string Bucket) : this(new S3HttpClient(Options), Bucket) { }

        /// <summary>폴더 경로 → 목록 접두어 ("" = 버킷 맨 위, 그 밖에는 "/" 로 끝남).</summary>
        static string ToPrefix(string Path)
        {
            if (string.IsNullOrEmpty(Path) || Path == "/") return "";
            return StringUtils.PathMaker(Path, "/", '/');
        }
        static bool MatchExtension(string Key, string Extension)
        {
            if (string.IsNullOrEmpty(Extension)) return true;
            string ext = Extension.Replace("*", "");
            if (ext.Length == 0) return true;
            if (ext[0] != '.') ext = "." + ext;
            return Key.TrimEnd('/').EndsWith(ext, StringComparison.OrdinalIgnoreCase);
        }

        public override List<string> GetItems(string Path, ItemType Type, string Extension = null) => GetItemsAsync(Path, Type, Extension).GetAwaiter().GetResult();
        public override async Task<List<string>> GetItemsAsync(string Path, ItemType Type, CancellationToken cancellationToken, string Extension = null)
        {
            var infos = await GetItemInfosAsync(Path, Type, cancellationToken, Extension).ConfigureAwait(false);
            var items = new List<string>(infos.Count);
            for (int i = 0; i < infos.Count; i++) items.Add(infos[i].Path);
            return items;
        }

        public override List<IOItemInfo> GetItemInfos(string Path, ItemType Type, string Extension = null) => GetItemInfosAsync(Path, Type, CancellationToken.None, Extension).GetAwaiter().GetResult();
        /// <summary>바로 아래 항목만 (구분 문자 "/" 로 묶어서), 1000개가 넘어도 끝까지 읽는다. 폴더가 먼저.</summary>
        public override async Task<List<IOItemInfo>> GetItemInfosAsync(string Path, ItemType Type, CancellationToken cancellationToken, string Extension = null)
        {
            string prefix = ToPrefix(Path);
            var dirs = new List<IOItemInfo>();
            var files = new List<IOItemInfo>();
            string token = null;
            do
            {
                var result = await Client.ListAsync(Bucket, prefix, "/", 1000, token, cancellationToken).ConfigureAwait(false);

                if ((Type & ItemType.Directory) != 0)
                {
                    foreach (var dir in result.Prefixes)
                        if (MatchExtension(dir, Extension)) dirs.Add(new S3IOItemInfo(dir, IOItemKind.Directory, null));
                }
                if ((Type & ItemType.File) != 0)
                {
                    foreach (var obj in result.Objects)
                    {
                        if (obj.Key == prefix || obj.Key.EndsWith("/")) continue; // 폴더 표시 객체
                        if (MatchExtension(obj.Key, Extension)) files.Add(new S3IOItemInfo(obj.Key, IOItemKind.File, obj));
                    }
                }
                token = result.NextToken;
            }
            while (token != null);

            dirs.AddRange(files);
            return dirs;
        }

        public override IOItemInfo GetInfo(string Path) => GetInfoAsync(Path).GetAwaiter().GetResult();
        /// <summary>객체 정보. 없으면 null — 표시 객체가 없는 폴더도 그 아래 객체가 있으면 폴더로 돌려준다.</summary>
        public override async Task<IOItemInfo> GetInfoAsync(string Path, CancellationToken cancellationToken)
        {
            if (string.IsNullOrEmpty(Path) || Path == "/") return new S3IOItemInfo("", IOItemKind.Directory, null);
            var info = await Client.HeadAsync(Bucket, Path, cancellationToken).ConfigureAwait(false);
            if (info != null) return new S3IOItemInfo(Path, info);
            if (await ExistDirectoryAsync(Path, cancellationToken).ConfigureAwait(false)) return new S3IOItemInfo(ToPrefix(Path), IOItemKind.Directory, null);
            return null;
        }

        /// <summary>폴더 아래의 모든 객체 (하위 폴더의 것과 폴더 표시 객체 포함). Path 가 "" / "/" 면 버킷 전체.</summary>
        public async Task<List<S3ObjectInfo>> GetAllObjectsAsync(string Path, CancellationToken cancellationToken)
        {
            string prefix = ToPrefix(Path);
            var all = new List<S3ObjectInfo>();
            string token = null;
            do
            {
                var result = await Client.ListAsync(Bucket, prefix, null, 1000, token, cancellationToken).ConfigureAwait(false);
                all.AddRange(result.Objects);
                token = result.NextToken;
            }
            while (token != null);
            return all;
        }

        public override void Delete(string Path) => DeleteAsync(Path).GetAwaiter().GetResult();
        public override Task DeleteAsync(string Path, CancellationToken cancellationToken) => Client.DeleteAsync(Bucket, Path, cancellationToken);
        public override void DeleteDirectory(string Path) => DeleteDirectoryAsync(Path).GetAwaiter().GetResult();
        /// <summary>폴더 표시 객체만 지운다 (안의 객체는 그대로).</summary>
        public override Task DeleteDirectoryAsync(string Path, CancellationToken cancellationToken) => Client.DeleteAsync(Bucket, ToPrefix(Path), cancellationToken);

        /// <summary>Recursive 면 폴더 아래의 모든 객체를 지운다 (1000개씩 묶어서). 지우지 못한 것이 있으면 <see cref="S3DeleteException"/>.</summary>
        public void DeleteDirectory(string Path, bool Recursive) => DeleteDirectoryAsync(Path, Recursive, CancellationToken.None).GetAwaiter().GetResult();
        public async Task DeleteDirectoryAsync(string Path, bool Recursive, CancellationToken cancellationToken)
        {
            if (!Recursive) { await DeleteDirectoryAsync(Path, cancellationToken).ConfigureAwait(false); return; }
            var all = await GetAllObjectsAsync(Path, cancellationToken).ConfigureAwait(false);
            var keys = new List<string>(Math.Min(all.Count, 1000));
            for (int i = 0; i < all.Count; i++)
            {
                keys.Add(all[i].Key);
                if (keys.Count == 1000 || i == all.Count - 1)
                {
                    var errors = await Client.DeleteManyAsync(Bucket, keys, cancellationToken).ConfigureAwait(false);
                    if (errors != null && errors.Count > 0) throw new S3DeleteException(errors);
                    keys.Clear();
                }
            }
        }

        /// <summary>폴더 옮기기 / 이름 바꾸기. S3 에는 없는 동작이라 안의 객체를 모두 복사한 뒤 원래 것을 지운다 (객체 수만큼 걸림).</summary>
        public void MoveDirectory(string OriginalPath, string DestinationPath) => MoveDirectoryAsync(OriginalPath, DestinationPath, CancellationToken.None).GetAwaiter().GetResult();
        public async Task MoveDirectoryAsync(string OriginalPath, string DestinationPath, CancellationToken cancellationToken)
        {
            string from = ToPrefix(OriginalPath), to = ToPrefix(DestinationPath);
            if (from.Length == 0 || to.Length == 0) throw new IOException("버킷 맨 위는 옮길 수 없습니다.", unchecked((int)0x80070057));
            if (to.StartsWith(from, StringComparison.Ordinal)) throw new IOException("폴더를 자기 안으로 옮길 수 없습니다.", unchecked((int)0x80070057));
            var all = await GetAllObjectsAsync(from, cancellationToken).ConfigureAwait(false);
            for (int i = 0; i < all.Count; i++)
                await CopyAsync(all[i].Key, to + all[i].Key.Substring(from.Length), Bucket, all[i].Length, cancellationToken).ConfigureAwait(false);
            await DeleteDirectoryAsync(from, true, cancellationToken).ConfigureAwait(false);
        }

        public override bool Exist(string Path) => ExistAsync(Path).GetAwaiter().GetResult();
        public override async Task<bool> ExistAsync(string Path, CancellationToken cancellationToken) => await GetInfoAsync(Path, cancellationToken).ConfigureAwait(false) != null;
        public override bool ExistDirectory(string Path) => ExistDirectoryAsync(Path).GetAwaiter().GetResult();
        /// <summary>폴더 표시 객체가 있거나, 그 아래 객체가 하나라도 있으면 true.</summary>
        public override async Task<bool> ExistDirectoryAsync(string Path, CancellationToken cancellationToken)
        {
            string prefix = ToPrefix(Path);
            if (prefix.Length == 0) return true;
            var result = await Client.ListAsync(Bucket, prefix, null, 1, null, cancellationToken).ConfigureAwait(false);
            return result.Objects.Count > 0;
        }

        public override void CreateDirectory(string Path) => CreateDirectoryAsync(Path).GetAwaiter().GetResult();
        public override Task CreateDirectoryAsync(string Path, CancellationToken cancellationToken) => Client.PutAsync(Bucket, ToPrefix(Path), Stream.Null, 0, "application/x-directory", cancellationToken);

        public override void Create(string Path) => CreateAsync(Path).GetAwaiter().GetResult();
        public override Task CreateAsync(string Path, CancellationToken cancellationToken)
        {
            if (Path[Path.Length - 1] == SeparatorChar) throw new IOException("Path does not allow directory!!", unchecked((int)0x80070057));
            return Client.PutAsync(Bucket, Path, Stream.Null, 0, null, cancellationToken);
        }

        public override void Write(string Path, Stream Data) => WriteAsync(Path, Data, CancellationToken.None).GetAwaiter().GetResult();
        /// <summary>
        /// Data 의 지금 위치부터 끝까지 올린다 (Data 는 닫지 않음).
        /// 길이를 알고 <see cref="MultipartThreshold"/> 이하면 한 번에, 아니면 <see cref="PartSize"/> 씩 나눠 올린다 (실패하면 올리던 것을 취소).
        /// </summary>
        public override async Task WriteAsync(string Path, Stream Data, CancellationToken cancellationToken)
        {
            if (Data.CanSeek)
            {
                long length = Data.Length - Data.Position;
                if (length <= MultipartThreshold)
                {
                    await Client.PutAsync(Bucket, Path, Data, length, null, cancellationToken).ConfigureAwait(false);
                    return;
                }
            }

            int partSize = Math.Max(PartSize, 5 * 1024 * 1024);
            var buffer = new byte[partSize];
            int n = await FillAsync(Data, buffer, cancellationToken).ConfigureAwait(false);
            if (n < partSize)
            {
                await Client.PutAsync(Bucket, Path, new MemoryStream(buffer, 0, n, false), n, null, cancellationToken).ConfigureAwait(false);
                return;
            }

            string uploadId = await Client.StartMultipartAsync(Bucket, Path, null, cancellationToken).ConfigureAwait(false);
            try
            {
                var etags = new List<string>();
                while (n > 0)
                {
                    etags.Add(await Client.UploadPartAsync(Bucket, Path, uploadId, etags.Count + 1, new MemoryStream(buffer, 0, n, false), n, cancellationToken).ConfigureAwait(false));
                    n = n == partSize ? await FillAsync(Data, buffer, cancellationToken).ConfigureAwait(false) : 0;
                }
                await Client.CompleteMultipartAsync(Bucket, Path, uploadId, etags, cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                try { await Client.AbortMultipartAsync(Bucket, Path, uploadId, CancellationToken.None).ConfigureAwait(false); } catch { }
                throw;
            }
        }
        /// <summary>버퍼가 차거나 스트림이 끝날 때까지 읽는다.</summary>
        static async Task<int> FillAsync(Stream Data, byte[] Buffer, CancellationToken cancellationToken)
        {
            int total = 0;
            while (total < Buffer.Length)
            {
                int n = await Data.ReadAsync(Buffer, total, Buffer.Length - total, cancellationToken).ConfigureAwait(false);
                if (n <= 0) break;
                total += n;
            }
            return total;
        }

        public override void Copy(string OriginalPath, string DestinationPath) => CopyAsync(OriginalPath, DestinationPath).GetAwaiter().GetResult();
        public override Task CopyAsync(string OriginalPath, string DestinationPath, CancellationToken cancellationToken) => CopyAsync(OriginalPath, DestinationPath, Bucket, -1, cancellationToken);
        public Task CopyAsync(string OriginalPath, string DestinationPath, string DestinationBucket, CancellationToken cancellationToken) => CopyAsync(OriginalPath, DestinationPath, DestinationBucket, -1, cancellationToken);
        /// <summary>
        /// 서버 안에서 복사. <see cref="MaxSingleCopy"/> 를 넘으면 <see cref="CopyPartSize"/> 씩 조각 복사 (실패하면 취소).
        /// </summary>
        /// <param name="Length">원본 크기 (이미 알면 넘겨서 요청 하나를 줄임, 모르면 0 보다 작게).</param>
        public async Task CopyAsync(string OriginalPath, string DestinationPath, string DestinationBucket, long Length, CancellationToken cancellationToken)
        {
            if (Length < 0)
            {
                var info = await Client.HeadAsync(Bucket, OriginalPath, cancellationToken).ConfigureAwait(false);
                if (info == null) throw new FileNotFoundException("S3: 원본이 없습니다.", OriginalPath);
                Length = info.Length;
            }
            if (Length <= MaxSingleCopy)
            {
                await Client.CopyAsync(Bucket, OriginalPath, DestinationBucket, DestinationPath, cancellationToken).ConfigureAwait(false);
                return;
            }

            long partSize = Math.Min(Math.Max(CopyPartSize, 5L * 1024 * 1024), 5L * 1024 * 1024 * 1024);
            if (Length / partSize >= 10000) partSize = Length / 10000 + 1; // 조각은 10000개까지
            string uploadId = await Client.StartMultipartAsync(DestinationBucket, DestinationPath, null, cancellationToken).ConfigureAwait(false);
            try
            {
                var etags = new List<string>();
                for (long offset = 0; offset < Length; offset += partSize)
                    etags.Add(await Client.CopyPartAsync(Bucket, OriginalPath, offset, Math.Min(partSize, Length - offset), DestinationBucket, DestinationPath, uploadId, etags.Count + 1, cancellationToken).ConfigureAwait(false));
                await Client.CompleteMultipartAsync(DestinationBucket, DestinationPath, uploadId, etags, cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                try { await Client.AbortMultipartAsync(DestinationBucket, DestinationPath, uploadId, CancellationToken.None).ConfigureAwait(false); } catch { }
                throw;
            }
        }

        /// <summary>읽기 전용 (S3 는 읽기 / 쓰기를 한 스트림에서 못 함) — <see cref="OpenRead(string)"/> 와 같다.</summary>
        public override Stream Open(string Path) => OpenReadAsync(Path, CancellationToken.None).GetAwaiter().GetResult();
        public override Task<Stream> OpenAsync(string Path, CancellationToken cancellationToken) => OpenReadAsync(Path, cancellationToken);

        public override Stream OpenRead(string Path) => OpenReadAsync(Path, CancellationToken.None).GetAwaiter().GetResult();
        public override Task<Stream> OpenReadAsync(string Path, CancellationToken cancellationToken) => Client.GetAsync(Bucket, Path, 0, -1, cancellationToken);

        /// <summary>객체의 한 부분만 읽는다 (Range 요청). Count 가 0 보다 작으면 끝까지.</summary>
        public Stream OpenRead(string Path, long Offset, long Count) => OpenReadAsync(Path, Offset, Count, CancellationToken.None).GetAwaiter().GetResult();
        public Task<Stream> OpenReadAsync(string Path, long Offset, long Count, CancellationToken cancellationToken) => Client.GetAsync(Bucket, Path, Offset, Count, cancellationToken);

        /// <summary>쓴 내용을 임시 파일에 모았다가 스트림을 닫을 때 올린다 (올리기 실패는 Dispose 에서 예외).</summary>
        public override Stream OpenWrite(string Path) => new S3IOWriteStream(this, Path);
        public override Task<Stream> OpenWriteAsync(string Path, CancellationToken cancellationToken) => Task.FromResult<Stream>(new S3IOWriteStream(this, Path));

        public override void Append(string Path, Stream Data) { throw new NotSupportedException("S3 can't append!!"); }
        public override Task AppendAsync(string Path, Stream Data, CancellationToken cancellationToken) { throw new NotSupportedException("S3 can't append!!"); }

        public override void SetTimestamp(string Path, DateTime Timestamp, IOItemKind Kind = IOItemKind.None)
        {
            //User-defined object metadata -> https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingMetadata.html#UserMetadata
            throw new NotSupportedException("S3 can't modify timestamp!!");
        }
        public override void Dispose()
        {
            if (DisposeClient) Client?.Dispose();
        }
    }
}
