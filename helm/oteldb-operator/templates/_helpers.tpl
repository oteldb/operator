{{- define "oteldb-operator.selectorLabels" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "oteldb-operator.labels" -}}
{{ include "oteldb-operator.selectorLabels" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "oteldb-operator.role" -}}
{{- $role := .root.Files.Get (printf "files/%s.yaml" .file) | fromYaml -}}
{{- $name := printf "%s-%s" .root.Release.Name (.file | replace "_" "-") -}}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: {{ $role.kind }}
metadata:
  name: {{ $name }}
  labels:
    {{- include "oteldb-operator.labels" .root | nindent 4 }}
rules:
  {{- toYaml $role.rules | nindent 2 }}
{{- if .bind }}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: {{ $role.kind }}Binding
metadata:
  name: {{ $name }}
  labels:
    {{- include "oteldb-operator.labels" .root | nindent 4 }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: {{ $role.kind }}
  name: {{ $name }}
subjects:
  - kind: ServiceAccount
    name: {{ .root.Release.Name }}
    namespace: {{ .root.Release.Namespace }}
{{- end }}
{{- end }}
