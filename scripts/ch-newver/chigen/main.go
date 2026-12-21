// chigen：用 Altinity clickhouse-operator 自己的程式碼（normalizer＋config generator），把 CHI／CHK 轉成
// operator 會寫進 configmap 的 ClickHouse／Keeper 設定檔，給本機 docker 測試用（scripts/ch-newver/run.sh 會編譯並呼叫它）。
// 不連 k8s：operator 設定從 helm template 攤出來的目錄讀（-chop），Secret 一律讀不到（我們的 CR 只有 cluster secret 用
// valueFrom，operator 本來就只把它轉成 from_env，不會去讀值）。
//
// 輸出（-out）：
//   chi/<pod>/{config.d,users.d,conf.d}/*.xml   掛到 /etc/clickhouse-server/ 底下同名目錄（等同 operator 的三個 configmap）
//   chk/<pod>/{keeper_config.d,conf.d}/*.xml     掛到 /etc/clickhouse-keeper/ 底下
//   hosts.tsv                                    kind、pod 名稱、remote_servers／raft 用的主機名
//
// 用法：chigen -chop <operator 設定目錄>/config.yaml -chi clickhouse.yaml -chk clickhouse-keeper.yaml -ips ip1,ip2 -out <dir>
//   -ips：operator 會把各 CHI pod 的 IP 併進 default 的 networks（DefaultUserAdditionalIPs），這裡傳 docker 容器的固定 IP。
//   環境變數 OPERATOR_POD_IP：operator 帳號的 networks 只放這個 IP（同線上行為）。
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	core "k8s.io/api/core/v1"
	"sigs.k8s.io/yaml"

	chk "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse-keeper.altinity.com/v1"
	chi "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/chop"
	"github.com/altinity/clickhouse-operator/pkg/interfaces"
	chiConfig "github.com/altinity/clickhouse-operator/pkg/model/chi/config"
	chiNormalizer "github.com/altinity/clickhouse-operator/pkg/model/chi/normalizer"
	chkConfig "github.com/altinity/clickhouse-operator/pkg/model/chk/config"
	chkNormalizer "github.com/altinity/clickhouse-operator/pkg/model/chk/normalizer"
	commonNormalizer "github.com/altinity/clickhouse-operator/pkg/model/common/normalizer"
	"github.com/altinity/clickhouse-operator/pkg/model/managers"
)

func die(format string, a ...any) {
	fmt.Fprintf(os.Stderr, "chigen: "+format+"\n", a...)
	os.Exit(1)
}

func writeFiles(dir string, files map[string]string) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		die("mkdir %s: %v", dir, err)
	}
	for name, content := range files {
		if strings.Contains(name, "/") {
			die("unexpected file name %q", name)
		}
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			die("write %s: %v", name, err)
		}
	}
}

func readYAML(path string, into any) {
	b, err := os.ReadFile(path)
	if err != nil {
		die("read %s: %v", path, err)
	}
	if err := yaml.UnmarshalStrict(b, into); err != nil {
		die("parse %s: %v", path, err)
	}
}

func noSecrets(namespace, name string) (*core.Secret, error) {
	return nil, fmt.Errorf("chigen: secret %s/%s is not available offline", namespace, name)
}

func main() {
	chopPath := flag.String("chop", "", "operator config.yaml (helm-rendered layout)")
	chiPath := flag.String("chi", "", "ClickHouseInstallation yaml")
	chkPath := flag.String("chk", "", "ClickHouseKeeperInstallation yaml")
	ips := flag.String("ips", "", "comma-separated CHI pod IPs (DefaultUserAdditionalIPs)")
	out := flag.String("out", "", "output dir")
	flag.Parse()
	if *chopPath == "" || *chiPath == "" || *chkPath == "" || *out == "" {
		die("-chop, -chi, -chk and -out are required")
	}

	chop.New(nil, nil, *chopPath)
	var hosts []string

	// --- CHI：跟 worker.buildCR 第二階段一樣帶 pod IP 重新正規化
	var srcCHI chi.ClickHouseInstallation
	readYAML(*chiPath, &srcCHI)
	opts := commonNormalizer.NewOptions[chi.ClickHouseInstallation]()
	if *ips != "" {
		opts.DefaultUserAdditionalIPs = strings.Split(*ips, ",")
	}
	cr, err := chiNormalizer.New(noSecrets).CreateTemplated(&srcCHI, opts)
	if err != nil {
		die("normalize CHI: %v", err)
	}
	gen := managers.NewConfigFilesGenerator(managers.FilesGeneratorTypeClickHouse, cr, &chiConfig.GeneratorOptions{
		Users:          cr.GetSpecT().GetConfiguration().GetUsers(),
		Profiles:       cr.GetSpecT().GetConfiguration().GetProfiles(),
		Quotas:         cr.GetSpecT().GetConfiguration().GetQuotas(),
		Settings:       cr.GetSpecT().GetConfiguration().GetSettings(),
		Files:          cr.GetSpecT().GetConfiguration().GetFiles(),
		DistributedDDL: cr.GetSpecT().GetDefaults().GetDistributedDDL(),
	})
	common := gen.CreateConfigFiles(interfaces.FilesGroupCommon, chiConfig.NewFilesGeneratorOptions())
	users := gen.CreateConfigFiles(interfaces.FilesGroupUsers)
	namer := managers.NewNameManager(managers.NameManagerTypeClickHouse)
	cr.WalkHosts(func(host *chi.Host) error {
		pod := namer.Name(interfaces.NamePod, host)
		base := filepath.Join(*out, "chi", pod)
		writeFiles(filepath.Join(base, "config.d"), common)
		writeFiles(filepath.Join(base, "users.d"), users)
		writeFiles(filepath.Join(base, "conf.d"), gen.CreateConfigFiles(interfaces.FilesGroupHost, chiConfig.NewFilesGeneratorOptions().SetHost(host)))
		hosts = append(hosts, fmt.Sprintf("chi\t%s\t%s", pod, namer.Name(interfaces.NameInstanceHostname, host)))
		return nil
	})

	// --- CHK
	var srcCHK chk.ClickHouseKeeperInstallation
	readYAML(*chkPath, &srcCHK)
	kcr, err := chkNormalizer.New().CreateTemplated(&srcCHK, commonNormalizer.NewOptions[chk.ClickHouseKeeperInstallation]())
	if err != nil {
		die("normalize CHK: %v", err)
	}
	kgen := managers.NewConfigFilesGenerator(managers.FilesGeneratorTypeKeeper, kcr, &chkConfig.GeneratorOptions{
		Settings: kcr.GetSpecT().GetConfiguration().GetSettings(),
		Files:    kcr.GetSpecT().GetConfiguration().GetFiles(),
	})
	kcommon := kgen.CreateConfigFiles(interfaces.FilesGroupCommon, chkConfig.NewFilesGeneratorOptions())
	knamer := managers.NewNameManager(managers.NameManagerTypeKeeper)
	kcr.WalkHosts(func(host *chi.Host) error {
		pod := knamer.Name(interfaces.NamePod, host)
		base := filepath.Join(*out, "chk", pod)
		writeFiles(filepath.Join(base, "keeper_config.d"), kcommon)
		writeFiles(filepath.Join(base, "conf.d"), kgen.CreateConfigFiles(interfaces.FilesGroupHost, chkConfig.NewFilesGeneratorOptions().SetHost(host)))
		hosts = append(hosts, fmt.Sprintf("chk\t%s\t%s", pod, knamer.Name(interfaces.NameInstanceHostname, host)))
		return nil
	})

	sort.Strings(hosts)
	if err := os.WriteFile(filepath.Join(*out, "hosts.tsv"), []byte(strings.Join(hosts, "\n")+"\n"), 0o644); err != nil {
		die("write hosts.tsv: %v", err)
	}
}
