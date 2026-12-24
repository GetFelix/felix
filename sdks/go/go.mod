module github.com/GetFelix/felix/sdks/go

go 1.26

// Each holds libfelix for one platform. scripts/check_release_version.py keeps
// them at this module's version.
require (
	github.com/GetFelix/felix-go-native/darwin_amd64 v0.9.0-preview.0
	github.com/GetFelix/felix-go-native/darwin_arm64 v0.9.0-preview.0
	github.com/GetFelix/felix-go-native/linux_amd64 v0.9.0-preview.0
	github.com/GetFelix/felix-go-native/linux_arm64 v0.9.0-preview.0
	github.com/GetFelix/felix-go-native/windows_amd64 v0.9.0-preview.0
	github.com/GetFelix/felix-go-native/windows_arm64 v0.9.0-preview.0
)
