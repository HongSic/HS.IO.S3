using System;
using System.IO;

namespace HS.IO.S3
{
    /// <summary>
    /// <see cref="S3IOAdapter.OpenWrite"/> 의 쓰기 스트림. 쓴 내용을 임시 파일에 모았다가 닫을 때 한 번에 올린다
    /// (S3 는 올리기 전에 길이를 알아야 하고, 이어 쓰기가 없어서).
    /// </summary>
    public class S3IOWriteStream : Stream
    {
        readonly S3IOAdapter Adapter;
        readonly string Path;
        FileStream Temp;
        bool Closed;

        internal S3IOWriteStream(S3IOAdapter Adapter, string Path)
        {
            this.Adapter = Adapter;
            this.Path = Path;
            Temp = new FileStream(System.IO.Path.GetTempFileName(), FileMode.Create, FileAccess.ReadWrite, FileShare.None, 81920, FileOptions.DeleteOnClose);
        }

        /// <summary>true 로 두고 닫으면 올리지 않고 버린다.</summary>
        public bool Abort { get; set; }

        public override bool CanRead => false;
        public override bool CanSeek => false;
        public override bool CanWrite => !Closed;
        public override long Length => Temp.Length;
        public override long Position { get { return Temp.Position; } set { throw new NotSupportedException(); } }

        public override void Flush() { }
        public override int Read(byte[] buffer, int offset, int count) { throw new NotSupportedException(); }
        public override long Seek(long offset, SeekOrigin origin) { throw new NotSupportedException(); }
        public override void SetLength(long value) { throw new NotSupportedException(); }
        public override void Write(byte[] buffer, int offset, int count)
        {
            if (Closed) throw new ObjectDisposedException(nameof(S3IOWriteStream));
            Temp.Write(buffer, offset, count);
        }

        protected override void Dispose(bool disposing)
        {
            if (disposing && !Closed)
            {
                Closed = true;
                try
                {
                    if (!Abort)
                    {
                        Temp.Position = 0;
                        Adapter.Write(Path, Temp);
                    }
                }
                finally { Temp.Dispose(); }
            }
            base.Dispose(disposing);
        }
    }
}
