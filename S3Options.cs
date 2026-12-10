using System;

namespace HS.IO.S3
{
    /// <summary><see cref="S3HttpClient"/> 의 접속 정보.</summary>
    public class S3Options
    {
        /// <summary>서버 주소 (예: "https://minio.example.com:9000"). null 이면 AWS ("https://s3.{Region}.amazonaws.com").</summary>
        public string Endpoint { get; set; }
        /// <summary>리전. 호환 저장소는 보통 아무 값이나 되지만 서명에 들어가므로 서버 설정과 같아야 한다.</summary>
        public string Region { get; set; } = "us-east-1";
        public string AccessKey { get; set; }
        public string SecretKey { get; set; }
        /// <summary>임시 자격 증명의 세션 토큰 (없으면 null).</summary>
        public string SessionToken { get; set; }
        /// <summary>
        /// 버킷을 주소의 경로에 넣을지 ("서버/버킷/키") — false 면 호스트 이름에 ("버킷.서버/키").
        /// null 이면 Endpoint 를 줬을 때 true (호환 저장소), AWS 는 false (점이 든 버킷 이름은 true).
        /// </summary>
        public bool? PathStyle { get; set; }
        public TimeSpan Timeout { get; set; } = TimeSpan.FromMinutes(30);
    }
}
