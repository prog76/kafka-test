{{- define "name" -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "app.labels" -}}
{{- range $key, $value := .Values.labels }}
{{ $key }}: {{ $value | quote }}
{{- end }}
app.kubernetes.io/instance: {{ include "name" . }}
{{- end -}}

{{- define "app.deployment" -}}
{{- $commonEnv := dict "Kafka__Brokers" .root.Values.kafka.brokers "Kafka__Topic" .root.Values.kafka.topic "Kafka__Mode" .name -}}
{{- $env := merge (merge $commonEnv (index .root.Values .name).env) .root.Values.env -}}

apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ include "name" .root }}-{{ .name }}
  labels:
    {{- include "app.labels" .root | nindent 4 }}
    app.kubernetes.io/name: {{ .name }}
spec:
  replicas: {{ (index .root.Values .name).replicas }}
  selector:
    matchLabels:
      app.kubernetes.io/name: {{ .name }}
      {{- include "app.labels" .root | nindent 6 }}
  template:
    metadata:
      labels:
        app.kubernetes.io/name: {{ .name }}
        {{- include "app.labels" .root | nindent 8 }}
    spec:
      containers:
      - name: {{ .name }}
        image: {{ .root.Values.image.repository }}:{{ .root.Values.image.tag }}
        env:
        {{- range $key, $value := $env }}
        - name: {{ $key }}
          value: {{ $value | quote }}
        {{- end }}
        ports:
        - name: metrics
          containerPort: 8080
        resources:
          {{- toYaml .root.Values.resources | nindent 10 }}
{{- end -}}
