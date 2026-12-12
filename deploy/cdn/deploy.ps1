<#
Deploy (or update) the Tessera CDN stack and grant it read access to the bucket.

  deploy/cdn/deploy.ps1 -Bucket my-media -BucketRegion ap-southeast-2 [-Root tessera]

Needs AWS credentials in the environment (AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY)
allowed to manage CloudFormation, CloudFront and the bucket policy. Writes
TESSERA_CDN_KEY (generated once), TESSERA_CDN_URL and TESSERA_CDN_BUCKET to
secrets.local.env; the API picks them up and points media URLs at the CDN.
#>
param(
  [Parameter(Mandatory = $true)][string]$Bucket,
  [Parameter(Mandatory = $true)][string]$BucketRegion,
  [string]$Root = "tessera",
  [string]$StackName = "tessera-cdn",
  [string]$StackRegion = $BucketRegion,
  [string]$Secrets = "secrets.local.env"
)
$ErrorActionPreference = "Stop"
$here = Split-Path -Parent $MyInvocation.MyCommand.Path

function Get-Secret([string]$name) {
  if (-not (Test-Path $Secrets)) { return $null }
  foreach ($line in Get-Content $Secrets) {
    if ($line -match "^\s*$name\s*=\s*(.+)$") { return $matches[1].Trim().Trim('"') }
  }
  return $null
}
function Set-Secret([string]$name, [string]$value) {
  $lines = if (Test-Path $Secrets) { @(Get-Content $Secrets) } else { @() }
  $found = $false
  $out = foreach ($l in $lines) { if ($l -match "^\s*$name\s*=") { $found = $true; "$name=$value" } else { $l } }
  if (-not $found) { $out = @($out) + "$name=$value" }
  $path = if ([System.IO.Path]::IsPathRooted($Secrets)) { $Secrets } else { Join-Path (Get-Location) $Secrets }
  [System.IO.File]::WriteAllLines($path, [string[]]$out)
}

# The CDN token key: generated once, kept in secrets.local.env.
$key = Get-Secret "TESSERA_CDN_KEY"
if (-not $key) {
  $bytes = New-Object byte[] 32
  [System.Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($bytes)
  $key = [Convert]::ToBase64String($bytes).TrimEnd('=').Replace('+', '-').Replace('/', '_')
  Set-Secret "TESSERA_CDN_KEY" $key
  "generated TESSERA_CDN_KEY in $Secrets"
}

# Render the function into the template (the key arrives as the NoEcho parameter).
$js = (Get-Content "$here\token-function.js" -Raw).Replace("__CDN_KEY__", '${CdnKey}')
$indented = ($js -split "`r?`n" | ForEach-Object { "        $_" }) -join "`n"
$template = (Get-Content "$here\cloudfront.yaml" -Raw).Replace("__FUNCTION_CODE__", $indented)
$rendered = Join-Path ([System.IO.Path]::GetTempPath()) "tessera-cdn-rendered.yaml"
[System.IO.File]::WriteAllText($rendered, $template.Replace("`r`n", "`n"))

aws cloudformation deploy --region $StackRegion --stack-name $StackName --template-file $rendered `
  --parameter-overrides "BucketName=$Bucket" "BucketRegion=$BucketRegion" "CdnKey=$key" --no-fail-on-empty-changeset
if ($LASTEXITCODE -ne 0) { throw "stack deploy failed" }
Remove-Item $rendered -ErrorAction SilentlyContinue
$outputs = aws cloudformation describe-stacks --region $StackRegion --stack-name $StackName --query "Stacks[0].Outputs" --output json | ConvertFrom-Json
$arn = ($outputs | Where-Object { $_.OutputKey -eq "DistributionArn" }).OutputValue
$domain = ($outputs | Where-Object { $_.OutputKey -eq "DomainName" }).OutputValue

# Bucket policy: add (or replace) one statement letting only this distribution read
# Tessera's prefix. Other statements are kept as they are.
$sid = "TesseraCdnRead"
$existing = aws s3api get-bucket-policy --bucket $Bucket --query Policy --output text 2>$null
$policy = if ($LASTEXITCODE -eq 0 -and $existing) { $existing | ConvertFrom-Json } else { [pscustomobject]@{ Version = "2012-10-17"; Statement = @() } }
$statements = @($policy.Statement | Where-Object { $_.Sid -ne $sid })
$statements += [pscustomobject]@{
  Sid = $sid; Effect = "Allow"
  Principal = @{ Service = "cloudfront.amazonaws.com" }
  Action = "s3:GetObject"
  Resource = "arn:aws:s3:::$Bucket/$Root/*"
  Condition = @{ StringEquals = @{ "AWS:SourceArn" = $arn } }
}
$policy.Statement = $statements
$policyFile = Join-Path ([System.IO.Path]::GetTempPath()) "tessera-bucket-policy.json"
[System.IO.File]::WriteAllText($policyFile, ($policy | ConvertTo-Json -Depth 10))
aws s3api put-bucket-policy --bucket $Bucket --policy "file://$policyFile"
if ($LASTEXITCODE -ne 0) { throw "bucket policy update failed" }
Remove-Item $policyFile -ErrorAction SilentlyContinue

Set-Secret "TESSERA_CDN_URL" "https://$domain"
Set-Secret "TESSERA_CDN_BUCKET" $Bucket
"CDN ready: https://$domain (distribution $arn); TESSERA_CDN_URL and TESSERA_CDN_BUCKET written to $Secrets"
