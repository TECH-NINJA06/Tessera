// CloudFront viewer-request function (JavaScript runtime 2.0): Tessera's CDN token
// check. Spec: "Signed playback works; expired token rejected at the edge".
//
// Every media object URL the Tessera edge hands out carries ?t=<exp>.<mac>, where
//   mac = base64url(HMAC-SHA256(key, "cdn|" + <revision folder> + "|" + exp))
// and <revision folder> is the object path up to and including the folder before
// /cmaf/, /thumbs/ or /captions/ (`tessera_tokens::cdn_token` in Rust). One token
// covers one revision's media and nothing else in the bucket. The token is dropped
// before the cache lookup, so all viewers share one cached copy.
//
// __CDN_KEY__ is replaced at deploy time (CloudFormation parameter, NoEcho).
var crypto = require('crypto');
var KEY = '__CDN_KEY__';
var FOLDERS = ['/cmaf/', '/thumbs/', '/captions/'];

function deny(status, reason) {
  return {
    statusCode: status,
    statusDescription: status === 403 ? 'Forbidden' : 'Bad Request',
    headers: {
      'cache-control': { value: 'no-store' },
      'x-tessera-reason': { value: reason },
      'access-control-allow-origin': { value: '*' }
    }
  };
}

function handler(event) {
  var request = event.request;
  if (request.method === 'OPTIONS') {
    return request; // CORS preflight: answered by the response headers policy
  }
  if (request.method !== 'GET' && request.method !== 'HEAD') {
    return deny(403, 'method');
  }
  var path = request.uri.substring(1);
  if (path.indexOf('..') >= 0) {
    return deny(403, 'path');
  }
  var cut = -1;
  for (var i = 0; i < FOLDERS.length; i++) {
    var at = path.indexOf(FOLDERS[i]);
    if (at > 0 && (cut < 0 || at < cut)) {
      cut = at;
    }
  }
  if (cut < 0) {
    return deny(403, 'path');
  }
  var prefix = path.substring(0, cut + 1);
  var t = request.querystring.t && request.querystring.t.value;
  if (!t) {
    return deny(403, 'token.missing');
  }
  var dot = t.indexOf('.');
  if (dot <= 0) {
    return deny(403, 'token.malformed');
  }
  var expText = t.substring(0, dot);
  var exp = parseInt(expText, 10);
  if (!(exp > 0) || String(exp) !== expText) {
    return deny(403, 'token.malformed');
  }
  var mac = crypto.createHmac('sha256', KEY).update('cdn|' + prefix + '|' + expText).digest('base64url');
  if (mac !== t.substring(dot + 1)) {
    return deny(403, 'token.bad_signature');
  }
  if (exp <= Math.floor(Date.now() / 1000)) {
    return deny(403, 'token.expired');
  }
  request.querystring = {};
  return request;
}
