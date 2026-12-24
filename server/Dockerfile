FROM dart:stable AS build
WORKDIR /app
COPY relay_server.dart .
RUN dart compile exe relay_server.dart -o /app/relay_server

FROM scratch
COPY --from=build /runtime/ /
COPY --from=build /app/relay_server /app/relay_server
ENV PORT=8080
EXPOSE 8080
ENTRYPOINT ["/app/relay_server"]
