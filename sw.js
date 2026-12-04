/* Finance — 홈 화면(앱) 설치용 최소 서비스 워커 (2026-12-05)
 *
 * 캐시를 쓰지 않습니다. fetch 리스너는 등록만 되어 있고 respondWith()를 부르지 않으므로,
 * 모든 요청(페이지·데이터 동기화 Worker·GitHub API·WebAuthn)은 브라우저가 평소처럼
 * 그대로 네트워크로 보냅니다. 그래서 예전 파일이 캐시에 남거나, 동기화·지문 잠금이
 * 서비스 워커를 거치며 꼬이는 일이 없습니다. 오프라인 저장 기능도 없습니다.
 * 목적: 안드로이드 크롬이 이 사이트를 '설치 가능한 앱'으로 인식하도록 하는 것 하나뿐입니다.
 */
self.addEventListener('install', function () {
  self.skipWaiting();
});

self.addEventListener('activate', function (event) {
  event.waitUntil(self.clients.claim());
});

self.addEventListener('fetch', function () {
  /* 아무것도 가로채지 않음 — 브라우저 기본 네트워크 처리 */
});
