## v0.2.0 の変更点

ダウンロードを続けたまま、端末の進捗画面を何度でも開閉できるようになりました。[PR #1](https://github.com/hmjn023/oxget/pull/1)

- 端末で `oxget start` を実行すると、全体と選択中のファイルの進捗バーを表示します。テキスト表示には `--no-tui` を使います。
- `d` または `Ctrl+Z` で画面だけを閉じ、シェルに戻ります。HTTP接続は維持されるため、Range非対応のファイルも画面の開閉で再取得されません。
- 同じ保存先で `oxget attach` または `oxget start` を実行すると、実行中のワーカーに再接続できます。`--background` で起動したワーカーにも接続できます。
- `q`、`Ctrl+C`、`oxget stop` はワーカーも停止します。途中再開に対応しないファイルは停止後に先頭から取得します。

```sh
oxget start --background -d downloads
oxget attach -d downloads
```

## Linux binaries

対象CPUに合ったtar.gzをダウンロードしてください。

- `x86_64-unknown-linux-musl`: Intel / AMD 64-bit
- `aarch64-unknown-linux-musl`: ARM 64-bit

どちらもmuslを静的リンクし、glibc・OpenSSLなどの共有ライブラリを必要としません。ELFに動的ローダー・共有ライブラリ依存がないことをCIで検査しています。Linuxカーネルと、DNS解決に必要なOSのネットワーク設定は必要です。

SHA256SUMSと照合してから展開してください。

```sh
sha256sum --check --ignore-missing SHA256SUMS
tar -xzf oxget-VERSION-TARGET.tar.gz
./oxget-VERSION-TARGET/oxget --help
```

使い方とJSON・終了コードの仕様はREADMEに記載しています。更新前のワーカーが動いている場合は、`oxget stop -d 保存先`で停止してから新しい実行ファイルで起動してください。
