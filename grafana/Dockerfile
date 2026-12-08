FROM grafana/grafana:13.4.0
USER root
RUN mkdir /opt/weather-plugins && chown grafana /opt/weather-plugins
USER grafana
ENV GF_PATHS_PLUGINS=/opt/weather-plugins
RUN grafana cli --pluginsDir /opt/weather-plugins plugins install grafana-clickhouse-datasource 4.25.0
