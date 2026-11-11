#!/usr/bin/perl
# 掃描腳本共用的輸出遮罩（stdin → stdout，逐行即時輸出）。目標：不讓密碼／金鑰／token 出現在畫面與證據檔，
# 但保留判讀需要的資訊（ARN、角色名稱、檔名、UUID、路徑）。
#   0. JWT（eyJ… 以 . 分段）→ <jwt>
#   1. 長亂碼：40 字以上、幾乎沒有 - _ 分隔、同時有字母與數字 → <long>（base64、AWS secret、JWT 片段、hash）
#      保留：UUID（多個 -）、資源名稱（多個 - 或 _）、/ 開頭的路徑
#   2. 網址帳密 scheme://user:pass@ → user:***@
#   3. key=value／key: value，key 含 password/passwd/secret/token/key/credential → ***
#   4. XML <password>…</password> 這類標籤 → ***
#   5. SQL 的 BY '…'（含被截斷、沒有結尾引號的）→ BY '***'
#   6. YAML／diff 兩行寫法：「name: XXX_PASSWORD」下一行的「value: …」→ ***
use strict; use warnings;
$| = 1;
my $SENS = qr/(?:password|passwd|secret|token|credential|private[_-]?key|access[_-]?key|api[_-]?key|(?<![a-z_])key)/i;
my $prev_sens = 0;
while (my $l = <STDIN>) {
  $l =~ s{(^|[^A-Za-z0-9+/=_.-])([A-Za-z0-9+=_-][A-Za-z0-9+/=_-]{39,})}{
    my ($p, $t) = ($1, $2);
    (($t =~ tr/-_//) <= 1 && $t =~ /\d/ && $t =~ /[A-Za-z]/) ? "$p<long>" : "$p$t"
  }ge;
  $l =~ s{\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_.-]*}{<jwt>}g;
  $l =~ s{(://[^:/@\s]+:)[^@/\s]+@}{$1***@}g;
  $l =~ s#($SENS[A-Za-z0-9_]*["']?\s*[:=]\s*["']?)[^"'\s,)}<]+#${1}***#g;
  $l =~ s{(<([A-Za-z0-9_]*$SENS[A-Za-z0-9_]*)>)[^<]*}{$1***}gi;
  $l =~ s{(\bBY\s+)'[^'\n]*'?}{$1'***'}gi;
  if ($prev_sens) { $l =~ s{^([-+ ]?\s*value:\s*).+}{$1***}; }
  $prev_sens = ($l =~ /name:\s*\S*$SENS/i) ? 1 : 0;
  print $l;
}
