
$ErrorActionPreference = 'Stop'
$path = $env:FQDB_EASYTIER_HOST_DIRECTORY
$owner = [System.Security.Principal.WindowsIdentity]::GetCurrent().User
$sidType = [System.Security.Principal.SecurityIdentifier]
$allowed = @($owner.Value, 'S-1-5-18') | Select-Object -Unique
$inherit = (
    [System.Security.AccessControl.InheritanceFlags]::ContainerInherit -bor
    [System.Security.AccessControl.InheritanceFlags]::ObjectInherit
)
$full = [System.Security.AccessControl.FileSystemRights]::FullControl
$propagation = [System.Security.AccessControl.PropagationFlags]::None
$allow = [System.Security.AccessControl.AccessControlType]::Allow
if (-not [System.IO.Directory]::Exists($path)) {
    $acl = [System.Security.AccessControl.DirectorySecurity]::new()
    $acl.SetOwner($owner)
    $acl.SetAccessRuleProtection($true, $false)
    foreach ($sid in $allowed) {
        $identity = [System.Security.Principal.SecurityIdentifier]::new($sid)
        $rule = [System.Security.AccessControl.FileSystemAccessRule]::new($identity, $full, $inherit, $propagation, $allow)
        $acl.AddAccessRule($rule)
    }
    [System.IO.Directory]::CreateDirectory($path, $acl) | Out-Null
}
$current = [System.IO.Directory]::GetAccessControl($path)
$rules = @($current.GetAccessRules($true, $true, $sidType))
if (-not $current.AreAccessRulesProtected -or $current.GetOwner($sidType).Value -ne $owner.Value -or
    $rules.Count -ne @($allowed).Count) { throw 'Unexpected EasyTier host directory permissions' }
foreach ($sid in $allowed) {
    $match = @($rules | Where-Object { $_.IdentityReference.Value -eq $sid -and
        $_.FileSystemRights -eq $full -and $_.InheritanceFlags -eq $inherit -and
        $_.PropagationFlags -eq $propagation -and $_.AccessControlType -eq $allow -and -not $_.IsInherited })
    if ($match.Count -ne 1) { throw 'Unexpected EasyTier host directory access rule' }
}
