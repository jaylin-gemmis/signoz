{{/*
CronJob 與 backfill Job 共用的 pod spec。
參數：dict "root" $ "backfillDates" "<空白分隔的 YYYY-MM-DD 清單，或空字串>" ["extraEnv" <env 清單>]
backfillDates 為空時腳本自己算「EXPORT_TZ 的昨天」；非空時由 Indexed Job 的 JOB_COMPLETION_INDEX 挑一個。
extraEnv：一次性工作（oneoff-job.yaml）的 MODE 等參數。
這個 pod 不需要 ServiceAccount：INSERT INTO FUNCTION s3() 是在 ClickHouse server 裡執行，
S3 憑證來自 ClickHouse pod 的 SA（signoz-s3-reader → IRSA signoz-irsa-role）。
*/}}
{{- define "bi-export.podSpec" -}}
restartPolicy: Never
{{- with .root.Values.nodeSelector }}
nodeSelector:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .root.Values.tolerations }}
tolerations:
  {{- toYaml . | nindent 2 }}
{{- end }}
containers:
  - name: export
    image: {{ .root.Values.clickhouse.image }}
    command: ["bash", "/scripts/export.sh"]
    env:
      - name: CH_HOST
        value: {{ .root.Values.clickhouse.host | quote }}
      - name: CH_PORT
        value: {{ .root.Values.clickhouse.port | quote }}
      - name: CH_DATABASE
        value: {{ .root.Values.clickhouse.database | quote }}
      - name: CH_USER
        value: {{ required "clickhouse.user is required" .root.Values.clickhouse.user | quote }}
      # clickhouse-client 會自動讀這個環境變數當密碼（不經指令列）
      - name: CLICKHOUSE_PASSWORD
        valueFrom:
          secretKeyRef:
            name: {{ required "clickhouse.passwordSecret is required" .root.Values.clickhouse.passwordSecret | quote }}
            key: password
      - name: S3_BASE_URL
        value: {{ .root.Values.export.s3BaseUrl | quote }}
      - name: EXPORT_TZ
        value: {{ .root.Values.export.timezone | quote }}
      - name: QUERY_MAX_THREADS
        value: {{ .root.Values.export.queryMaxThreads | quote }}
      - name: QUERY_MAX_MEMORY_BYTES
        value: {{ int64 .root.Values.export.queryMaxMemoryBytes | quote }}
      - name: QUERY_MAX_SECONDS
        value: {{ .root.Values.export.queryMaxSeconds | quote }}
      - name: HOUR_RETRIES
        value: {{ .root.Values.export.hourRetries | quote }}
      - name: MAX_AGE_DAYS
        value: {{ .root.Values.export.maxAgeDays | quote }}
      - name: MAX_INGEST_LAG_SECONDS
        value: {{ .root.Values.export.maxIngestLagSeconds | quote }}
      {{- if .backfillDates }}
      - name: BACKFILL_DATES
        value: {{ .backfillDates | quote }}
      {{- end }}
      {{- with .extraEnv }}
      {{- toYaml . | nindent 6 }}
      {{- end }}
    resources:
      {{- toYaml .root.Values.job.resources | nindent 6 }}
    volumeMounts:
      - name: script
        mountPath: /scripts
volumes:
  - name: script
    configMap:
      name: bi-traces-export-script
{{- end }}

{{/* pod 的 label（新 cluster 的 SRE 規則與 NetworkPolicy 靠它；舊 cluster 不設＝不輸出 metadata） */}}
{{- define "bi-export.podMeta" -}}
{{- with .Values.podLabels }}
metadata:
  labels:
    {{- toYaml . | nindent 4 }}
{{- end }}
{{- end }}
