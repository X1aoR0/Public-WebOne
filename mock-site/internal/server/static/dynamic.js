window.setTimeout(function () {
  var content = document.getElementById("content");
  if (!content) {
    return;
  }

  var pageID = content.dataset.pageId || "unknown";
  content.dataset.renderState = "ready";
  content.innerHTML = [
    '<section class="client-rendered" data-rendered-page-id="' + pageID + '">',
    "  <h2>客户端渲染正文 " + pageID + "</h2>",
    "  <p>这段内容由 dynamic.js 延迟写入，用于验证浏览器渲染后的 DOM 采集。</p>",
    '  <ul class="dynamic-links">',
    '    <li><a href="/static/page/' + pageID + '">返回静态文章</a></li>',
    '    <li><a href="/media/image/' + pageID + '.jpg">动态配图</a></li>',
    "  </ul>",
    "</section>",
  ].join("");
}, 50);
