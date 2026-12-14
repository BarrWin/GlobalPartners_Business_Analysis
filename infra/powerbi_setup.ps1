# GlobalPartners - Power BI Windows instance setup (idempotent; safe to re-run).
# Installs the Visual C++ runtime, the Amazon Athena ODBC 2.x driver and Power BI Desktop,
# creates the "GlobalPartnersAthena" System DSN and copies the project files to the desktop.
param(
  [string]$Region = "us-east-1",
  [string]$Workgroup = "globalpartners-analytics",
  [string]$ResultsBucket = ""
)
$ErrorActionPreference = "Continue"
$ProgressPreference = "SilentlyContinue"
[Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12
Start-Transcript -Path C:\gp-setup.log -Append
New-Item -ItemType Directory -Force -Path C:\gp | Out-Null

if (-not $ResultsBucket) {
  $acct = (Invoke-RestMethod -Uri http://169.254.169.254/latest/dynamic/instance-identity/document -Headers @{
    "X-aws-ec2-metadata-token" = (Invoke-RestMethod -Method PUT -Uri http://169.254.169.254/latest/api/token -Headers @{"X-aws-ec2-metadata-token-ttl-seconds"="300"})
  }).accountId
  $ResultsBucket = "globalpartners-athena-results-$acct"
}

# 1. Visual C++ runtime (required by the Athena ODBC driver)
if (-not (Test-Path "HKLM:\SOFTWARE\Microsoft\VisualStudio\14.0\VC\Runtimes\x64")) {
  Invoke-WebRequest "https://aka.ms/vs/17/release/vc_redist.x64.exe" -OutFile C:\gp\vc_redist.x64.exe
  Start-Process C:\gp\vc_redist.x64.exe -ArgumentList "/install /quiet /norestart" -Wait
}

# 2. Amazon Athena ODBC 2.x driver (newest MSI linked from the AWS docs page)
if (-not (Get-OdbcDriver -Name "Amazon Athena ODBC (x64)" -ErrorAction SilentlyContinue)) {
  $page = Invoke-WebRequest "https://docs.aws.amazon.com/athena/latest/ug/odbc-v2-driver.html" -UseBasicParsing
  $msi = ([regex]'https://[^"<> ]+windows-amd64\.msi').Match($page.Content).Value
  Write-Output "Athena ODBC MSI: $msi"
  Invoke-WebRequest $msi -OutFile C:\gp\athena-odbc.msi
  Start-Process msiexec.exe -ArgumentList "/i C:\gp\athena-odbc.msi /qn /norestart" -Wait
}

# 3. System DSN used by Power BI (instance-profile credentials, Gold database)
if (-not (Get-OdbcDsn -Name "GlobalPartnersAthena" -DsnType System -ErrorAction SilentlyContinue)) {
  Add-OdbcDsn -Name "GlobalPartnersAthena" -DriverName "Amazon Athena ODBC (x64)" -DsnType System -Platform 64-bit `
    -SetPropertyValue @("AwsRegion=$Region", "Workgroup=$Workgroup", "Catalog=AwsDataCatalog", "Schema=gp_gold",
                        "S3OutputLocation=s3://$ResultsBucket/results/", "AuthenticationType=Instance Profile")
}

# 4. Power BI Desktop
$pbi = "C:\Program Files\Microsoft Power BI Desktop\bin\PBIDesktop.exe"
if (-not (Test-Path $pbi)) {
  Invoke-WebRequest "https://download.microsoft.com/download/8/8/0/880BCA75-79DD-466A-927D-1ABF1F5454B0/PBIDesktopSetup_x64.exe" -OutFile C:\gp\PBIDesktopSetup_x64.exe
  Start-Process C:\gp\PBIDesktopSetup_x64.exe -ArgumentList "-quiet -norestart ACCEPT_EULA=1" -Wait
}

# 5. Project files (build guide, Athena views, sample data) on the public desktop
Invoke-WebRequest "https://github.com/BarrWin/globalpartners_business_analysis/archive/refs/heads/main.zip" -OutFile C:\gp\repo.zip
Expand-Archive C:\gp\repo.zip -DestinationPath "C:\Users\Public\Desktop\GlobalPartners" -Force

# Summary
Write-Output "SUMMARY vc_runtime=$(Test-Path 'HKLM:\SOFTWARE\Microsoft\VisualStudio\14.0\VC\Runtimes\x64')"
Write-Output "SUMMARY athena_driver=$([bool](Get-OdbcDriver -Name 'Amazon Athena ODBC (x64)' -ErrorAction SilentlyContinue))"
Write-Output "SUMMARY dsn=$([bool](Get-OdbcDsn -Name 'GlobalPartnersAthena' -DsnType System -ErrorAction SilentlyContinue))"
Write-Output "SUMMARY powerbi_desktop=$(Test-Path $pbi)"
Write-Output "SUMMARY project_files=$(Test-Path 'C:\Users\Public\Desktop\GlobalPartners')"
Stop-Transcript
