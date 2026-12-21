# run.sh 用：把 helm template 產出的某個容器的 env，照 k8s 的規則解析成 docker --env-file 的 KEY=VALUE（每行一個）。
#   secretKeyRef → 讀 $CHNV_DIR/secrets/<name>.json（ch-app-users.sh 經 kubectl 替身建立的 Secret，data 為 base64）；
#   fieldRef     → 由參數 field.<fieldPath>=<值> 提供（例如 field.status.podIP=10.12.250.41）；
#   $(VAR)       → 只代入「清單中排在前面、已定義」的變數（k8s 規則；$$ 為字面 $；未定義的原樣保留）。
# 其他 valueFrom（configMapKeyRef、resourceFieldRef）或缺值一律中止，不默默給空字串。
# 用法：ruby render-env.rb <render.yaml> <Kind> <物件名稱> <容器名稱> <輸出檔> [field.<path>=<值> …]
#   另印出 [entrypoint, 參數…]（JSON）到 stdout，給 run.sh 照樣執行；command／args 裡的 $(VAR) 也照 k8s 規則以解析完的 env 代入
#   （代入後若含任何 Secret 的值就中止：密碼不能出現在 docker 指令列）。
require "yaml"
require "json"
require "base64"

render, kind, name, cname, out = ARGV.shift(5)
abort "usage: render-env.rb <render.yaml> <Kind> <name> <container> <out> [field.<path>=<v> …]" unless out
fields = ARGV.to_h { |a| k, v = a.split("=", 2); abort "參數格式：field.<path>=<值>（#{a}）" unless k&.start_with?("field.") && v; [k.delete_prefix("field."), v] }
secrets_dir = File.join(ENV.fetch("CHNV_DIR"), "secrets")

doc = YAML.load_stream(File.read(render)).compact.find { |d| d["kind"] == kind && d.dig("metadata", "name") == name } \
  or abort "render 裡找不到 #{kind}/#{name}"
spec = doc.dig("spec", "template", "spec") or abort "#{kind}/#{name} 沒有 pod template"
c = (spec["initContainers"].to_a + spec["containers"].to_a).find { |x| x["name"] == cname } \
  or abort "#{kind}/#{name} 沒有容器 #{cname}"
abort "#{kind}/#{name}/#{cname} 用了 envFrom，本工具不支援" if c["envFrom"]

env = {}
secret_values = []
expand = lambda do |s|
  s.gsub(/\$\$|\$\(([A-Za-z_][A-Za-z0-9_]*)\)/) { |m| m == "$$" ? "$" : (env.key?($1) ? env[$1] : m) }
end
(c["env"] || []).each do |e|
  n = e["name"]
  v = if e.key?("value")
        expand.(e["value"].to_s)
      elsif (r = e.dig("valueFrom", "secretKeyRef"))
        f = File.join(secrets_dir, "#{r["name"]}.json")
        File.exist?(f) or abort "#{n}：Secret #{r["name"]} 不存在（#{f}）"
        raw = JSON.parse(File.read(f)).dig("data", r["key"]) or abort "#{n}：Secret #{r["name"]} 沒有 key #{r["key"]}"
        Base64.decode64(raw).tap { |v| secret_values << v unless v.empty? }
      elsif (r = e.dig("valueFrom", "fieldRef"))
        fields.fetch(r["fieldPath"]) { abort "#{n}：fieldRef #{r["fieldPath"]} 沒有提供（加參數 field.#{r["fieldPath"]}=…）" }
      else
        abort "#{n}：不支援的 valueFrom #{e["valueFrom"].keys}"
      end
  abort "#{n} 含換行，--env-file 無法表示" if v.include?("\n")
  env[n] = v
end
File.open(out, File::WRONLY | File::CREAT | File::TRUNC, 0o600) { |f| env.each { |k, v| f.puts "#{k}=#{v}" } }
File.chmod(0o600, out)
# 輸出 [entrypoint, 參數…]：有 command 時 entrypoint＝command[0]、參數＝command[1..]＋args（k8s 語意：command 取代 image ENTRYPOINT）；
# 沒有 command 時 entrypoint 為 ""（用 image 預設）、參數＝args。
cmd = (c["command"] || []).map { |a| expand.(a.to_s) }
args = (c["args"] || []).map { |a| expand.(a.to_s) }
argv = cmd.empty? ? ["", *args] : [cmd[0], *cmd[1..], *args]
leak = argv.select { |a| secret_values.any? { |v| a.include?(v) } }
abort "#{kind}/#{name}/#{cname} 的 command／args 代入後含 Secret 的值，不能放進 docker 指令列" unless leak.empty?
puts JSON.generate(argv)
