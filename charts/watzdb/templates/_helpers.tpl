{{- define "watzdb.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "watzdb.fullname" -}}
{{- $name := include "watzdb.name" . -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" $name (printf "c%d" (int .Values.clusterId)) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "watzdb.labels" -}}
app.kubernetes.io/name: {{ include "watzdb.name" . }}
app.kubernetes.io/instance: {{ include "watzdb.fullname" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
watzdb.io/cluster-id: "{{ .Values.clusterId }}"
{{- range $k, $v := .Values.labels }}
{{ $k }}: {{ $v | quote }}
{{- end }}
{{- end -}}
