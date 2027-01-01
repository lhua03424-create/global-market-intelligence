# Fixed-URL fallback only. No credentials, cookies, redirects, retry or TLS overrides.
param([Parameter(Mandatory=$true)][string]$Destination)
$ErrorActionPreference = 'Stop'
$result = @{http_status=$null; failure_stage='UNKNOWN'; safe_error_code=$null}
$response = $null
$stream = $null
$file = $null
try {
    $request = [System.Net.HttpWebRequest]::Create('https://www.federalreserve.gov/newsevents/calendar.htm')
    $request.Method = 'GET'
    $request.UserAgent = 'GlobalMarketIntelligence/1.0'
    $request.AllowAutoRedirect = $false
    $request.Timeout = 20000
    $request.ReadWriteTimeout = 20000
    # Mirror Python-detected proxy in this child only; do not persist or display it.
    if ($env:https_proxy) { $request.Proxy = New-Object System.Net.WebProxy($env:https_proxy) }
    try { $response = $request.GetResponse() }
    catch [System.Net.WebException] {
        if ($_.Exception.Response) { $response = $_.Exception.Response }
        else { throw }
    }
    $result.http_status = [int]$response.StatusCode
    $result.failure_stage = 'HTTP'
    if ($result.http_status -ne 200) { $result.safe_error_code = 'http_error' }
    if ($response.ContentLength -gt 2097152) { $result.safe_error_code = 'response_too_large' }
    else {
        $stream = $response.GetResponseStream()
        $file = [System.IO.File]::Create($Destination)
        $buffer = New-Object byte[] 65536
        $size = 0
        while (($count = $stream.Read($buffer,0,$buffer.Length)) -gt 0) {
            $size += $count
            if ($size -gt 2097152) { $result.safe_error_code='response_too_large'; break }
            $file.Write($buffer,0,$count)
        }
    }
} catch [System.Net.WebException] {
    switch ($_.Exception.Status.ToString()) {
        'NameResolutionFailure' { $result.failure_stage='DNS'; $result.safe_error_code='dns_failure' }
        'ConnectFailure' { $result.failure_stage='TCP'; $result.safe_error_code='connection_failure' }
        'TrustFailure' { $result.failure_stage='TLS'; $result.safe_error_code='certificate_verification_error' }
        'SecureChannelFailure' { $result.failure_stage='TLS'; $result.safe_error_code='tls_handshake_error' }
        'Timeout' { $result.safe_error_code='timeout' }
        default { $result.safe_error_code='native_error' }
    }
} catch { $result.safe_error_code='native_error' }
finally {
    if ($file) { $file.Dispose() }
    if ($stream) { $stream.Dispose() }
    if ($response) { $response.Close() }
}
$result | ConvertTo-Json -Compress
