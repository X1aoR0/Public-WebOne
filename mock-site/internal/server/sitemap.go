package server

import "encoding/xml"

// sitemapURLSet 对应 sitemap.xml 的 urlset 根节点。
type sitemapURLSet struct {
	XMLName xml.Name     `xml:"urlset"`
	XMLNS   string       `xml:"xmlns,attr"`
	URLs    []sitemapURL `xml:"url"`
}

// sitemapURL 对应 sitemap.xml 中的单个 URL 条目。
type sitemapURL struct {
	Loc string `xml:"loc"`
}

// newSitemap 生成当前 mock 站点暴露给 URL Discovery 的初始 URL 集合。
func newSitemap(baseURL string) sitemapURLSet {
	return sitemapURLSet{
		XMLNS: "http://www.sitemaps.org/schemas/sitemap/0.9",
		URLs: []sitemapURL{
			{Loc: baseURL + "/feed/page/1"},
			{Loc: baseURL + "/static/page/1"},
			{Loc: baseURL + "/static/page/2"},
			{Loc: baseURL + "/dynamic/page/1"},
			{Loc: baseURL + "/fingerprint"},
			{Loc: baseURL + "/fingerprint/graphics"},
			{Loc: baseURL + "/media/image/1.jpg"},
		},
	}
}
