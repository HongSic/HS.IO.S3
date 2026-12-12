using System;
using System.Text.RegularExpressions;

namespace HS.IO.S3
{
    /// <summary>
    /// S3 / S3 호환 저장소의 <see cref="IOProvider"/> — <see cref="S3HttpClient"/> 로 버킷 하나 (<see cref="S3IOAdapter"/>) 를 연다.
    /// <code>
    /// IOProvider.Create("s3://minio.example.com:9000/버킷", new IOAuth("액세스 키", "비밀 키"));   // 호환 저장소 (https)
    /// IOProvider.Create("s3+http://127.0.0.1:9000/버킷", auth);                                   // http
    /// IOProvider.Create("s3:///버킷?region=ap-northeast-2", auth);                                // AWS (서버 자리를 비움, "aws" 도 됨)
    /// IOProvider.Create("s3://s3.ap-northeast-2.amazonaws.com/버킷", auth);                       // AWS (리전은 서버 이름에서)
    /// </code>
    /// 주소: s3://[액세스 키:비밀 키@]서버[:포트]/버킷[?region=리전&amp;pathstyle=true|false&amp;ssl=true|false&amp;timeout=초]
    /// <para>- 인증은 끝에 얹은 <see cref="IOAuth"/> (ID = 액세스 키, Secret = 비밀 키, Token = 세션 토큰) 가 먼저, 없으면 주소의 것.</para>
    /// <para>- region 을 안 주면 "us-east-1". pathstyle 을 안 주면 <see cref="S3Options.PathStyle"/> 의 기본 (서버를 주면 경로 방식).</para>
    /// <para>- IAM 역할 / SSO 처럼 AWSSDK 가 필요한 인증은 여기로 못 한다 — HS.IO.S3.AWS 의 S3AwsClient 로 직접 만든다.</para>
    /// </summary>
    public class S3IOProvider : IOProvider
    {
        static readonly Regex AwsHost = new Regex(@"^s3[.-]([a-z0-9-]+)\.amazonaws\.com(\.cn)?$", RegexOptions.IgnoreCase);

        public override string[] Schemes => new[] { "s3", "s3+http", "s3+https" };

        public override IOAdapter CreateAdapter(IOAddress Address, IOAuth Auth)
        {
            string bucket;
            var options = ToOptions(Address, Auth, out bucket);
            return new S3IOAdapter(new S3HttpClient(options), bucket);
        }

        /// <summary>주소 + 인증 → 접속 정보와 버킷 이름.</summary>
        public static S3Options ToOptions(IOAddress Address, IOAuth Auth, out string Bucket)
        {
            if (Address == null) throw new ArgumentNullException(nameof(Address));
            Auth = Auth ?? Address.Auth;
            if (Auth == null || string.IsNullOrEmpty(Auth.ID) || string.IsNullOrEmpty(Auth.Secret)) throw new ArgumentException("S3: 액세스 키 / 비밀 키가 필요합니다 (IOAuth 또는 주소의 \"키:비밀@\").");

            string[] segments = Address.Segments;
            if (segments.Length == 0) throw new ArgumentException("S3: 주소에 버킷이 없습니다 (s3://서버/버킷).");
            if (segments.Length > 1) throw new ArgumentException("S3: 주소에는 버킷까지만 적습니다 (그 아래 경로는 어댑터에 넘김): " + Address);
            Bucket = segments[0];

            var options = new S3Options { AccessKey = Auth.ID, SecretKey = Auth.Secret, SessionToken = string.IsNullOrEmpty(Auth.Token) ? null : Auth.Token };

            string region = Address.Get("region");
            string host = Address.Host;
            var aws = AwsHost.Match(host);
            if (aws.Success && Address.Port < 0)
            {
                // AWS 의 리전 끝점: 리전만 꺼내고 나머지는 AWS 기본대로 (버킷을 호스트 이름에)
                if (string.IsNullOrEmpty(region)) region = aws.Groups[1].Value;
            }
            else if (host.Length > 0 && !string.Equals(host, "aws", StringComparison.OrdinalIgnoreCase))
            {
                bool ssl = Address.Scheme != "s3+http" && (Address.GetBool("ssl") ?? true);
                options.Endpoint = (ssl ? "https://" : "http://") + host + (Address.Port > 0 ? ":" + Address.Port : "");
            }
            if (!string.IsNullOrEmpty(region)) options.Region = region;
            options.PathStyle = Address.GetBool("pathstyle");

            string timeout = Address.Get("timeout");
            if (!string.IsNullOrEmpty(timeout))
            {
                double seconds;
                if (!double.TryParse(timeout, System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture, out seconds) || seconds <= 0) throw new FormatException("S3: timeout 이 잘못되었습니다: " + timeout);
                options.Timeout = TimeSpan.FromSeconds(seconds);
            }
            return options;
        }
    }
}
