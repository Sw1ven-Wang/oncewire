const CopyPlugin = require('copy-webpack-plugin');
const path = require('path');

function appConfig(argv) {
  const mode = argv.mode === 'production' ? 'prod' : 'dev';
  const maxAssetSize = mode === 'prod' ? 360000 : 1512000;
  return {
    target: ['web', 'es2020'],
    entry: {
      index: path.resolve(__dirname, 'src/index.js'),
    },
    resolve: {
      alias: {
        'react-intl$': path.resolve(__dirname, 'src/lib/react-intl-compat.js'),
        'react-intl-original$': path.resolve(__dirname, 'node_modules/react-intl'),
      },
    },
    devtool: 'source-map',
    module: {
      rules: [
        {
          test: /\.jsx?$/,
          use: [
            {
              loader: 'babel-loader',
              options: {
                envName: mode === 'prod' ? 'production' : 'development',
              },
            },
          ],
          exclude: /node_modules/,
        },
      ],
    },
    output: {
      path: path.resolve(__dirname, 'umd'),
      filename: `[name].${mode}.js`,
      publicPath: '/umd/',
      module: true
    },
    experiments: {
      outputModule: true,
    },
    optimization: {
      runtimeChunk: 'single',
      minimize: (mode === 'prod'),
      minimizer: ['...']
    },
    performance: {
      maxEntrypointSize: maxAssetSize,
      maxAssetSize: maxAssetSize,
      assetFilter: function(assetFilename) {
        // Exclude all sourcemaps
        if (/\.map$/.test(assetFilename)) {
          return false;
        }
        return true;
      },
    },
    plugins: [
      new CopyPlugin({
        patterns: [
          { from: mode === 'prod' ? 'index.html' : 'index-dev.html', to: '[name][ext]' },
          ...['qrcodejs', 'material-icons', '@fontsource/roboto', '@formatjs/intl-segmenter'].map(pkg => ({
            from: 'node_modules/' + pkg + '/LICENSE' + (pkg.startsWith('@formatjs') ? '.md' : ''),
            to: 'licenses/' + path.basename(pkg) + '.txt',
          })),
          { from: 'node_modules/qrcodejs/qrcode.min.js', to: 'qrcode.min.js' },
          { from: 'node_modules/material-icons/iconfont/material-icons.woff2', to: 'fonts/[name][ext]' },
          ...['300-normal', '400-normal', '400-italic', '500-normal', '700-normal', '700-italic'].map(style => ({
            from: `node_modules/@fontsource/roboto/files/roboto-latin-${style}.woff2`,
            to: 'fonts/[name][ext]',
          })),
          ...['app', 'messaging'].map(name => ({
            from: `node_modules/firebase/firebase-${name}-compat.js`,
            to: '[name][ext]',
          })),
        ],
      }),
    ],
    externalsType: 'var',
    externals: {
      'qrcodejs': 'QRCode',
      'tinode-sdk': 'tinode',
    },
  };
}

function sdkConfig(production) {
  const mode = production ? 'production' : 'development';
  return {
    name: `sdk-${mode}`,
    optimization: {minimize: production},
    mode,
    target: ['web', 'es2020'],
    entry: [
      '@formatjs/intl-segmenter/polyfill.js',
      './vendor/tinode-js/src/tinode.js',
    ],
    output: {
      path: path.resolve(__dirname, 'umd'),
      filename: production ? 'tinode.prod.js' : 'tinode.dev.js',
      library: {name: 'tinode', type: 'umd'},
    },
    devtool: 'source-map',
  };
}

module.exports = (env, argv) => {
  const configs = [sdkConfig(false)];
  if (argv.mode === 'production') {
    configs.push(sdkConfig(true));
  }
  configs.push(appConfig(argv));
  configs.parallelism = 1;
  return configs;
};
