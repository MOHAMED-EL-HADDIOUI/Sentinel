{{/* Sentinel helpers */}}
{{- define "sentinel.fullname" -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "sentinel.labels" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "sentinel.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{ default "sentinel" .Values.serviceAccount.name }}
{{- else -}}
default
{{- end -}}
{{- end -}}

{{- define "sentinel.image" -}}
{{- $svc := .svc -}}
{{- $global := .global -}}
{{- printf "%s/%s:%s" $global.registry $svc.image.repository $svc.image.tag -}}
{{- end -}}
