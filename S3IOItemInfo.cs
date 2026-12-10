using HS.Utils.IO;
using System;

namespace HS.IO.S3
{
    public class S3IOItemInfo : IOItemInfo
    {
        /// <summary>HEAD 로 얻은 정보.</summary>
        internal S3IOItemInfo(string Path, S3ObjectInfo Object) : base(Path)
        {
            this.Object = Object;
            _Type = Object.ContentType;
            _Kind = string.Equals(_Type, "application/x-directory", StringComparison.OrdinalIgnoreCase) || Path.EndsWith("/") ? IOItemKind.Directory : IOItemKind.File;
        }
        /// <summary>목록에서 얻은 정보 (폴더면 Object 는 null).</summary>
        internal S3IOItemInfo(string Path, IOItemKind Kind, S3ObjectInfo Object) : base(Path)
        {
            this.Object = Object;
            _Kind = Kind;
            _Type = Kind == IOItemKind.Directory ? "application/x-directory" : null;
        }

        private string _Type;
        private IOItemKind _Kind;

        /// <summary>S3 가 준 정보 (목록에서 온 폴더는 null).</summary>
        public S3ObjectInfo Object { get; private set; }

        /// <summary>Content-Type (목록에서 온 파일은 모르므로 확장자).</summary>
        public override string Type => _Type ?? base.Type;
        public override IOItemKind Kind => _Kind;
        public override long Length => Object == null || _Kind == IOItemKind.Directory ? -1 : Object.Length;
        public override DateTime? ModifyTime => Object?.LastModified;
        /// <summary>S3 는 만든 시각이 따로 없다.</summary>
        public override DateTime? CreateTime => null;

        public string VersionID => Object?.VersionId;
        public string ETag => Object?.ETag;

        public override string ToString()
        {
            if (Kind == IOItemKind.File) return string.Format("[F] {0} ({1})", Path, ByteMeasure.NetworkString(Length, false, true, false, 2));
            else return $"[D] {Path}";
        }
    }
}
