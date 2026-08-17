package server

import (
	"html/template"
	"net/http"
)

// pageData 是页面模板的共享数据模型。
type pageData struct {
	ID         string
	SignSecret string
}

// mustParseTemplates 在服务启动时解析所有 HTML 模板。
// 模板错误属于启动期配置错误，直接 panic 比运行时隐藏错误更清晰。
func mustParseTemplates() *template.Template {
	return template.Must(template.ParseFS(embeddedFiles, "templates/*.html"))
}

// 统一的模版渲染入口
func (s *Server) render(w http.ResponseWriter, name string, data any) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := s.templates.ExecuteTemplate(w, name, data); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}
