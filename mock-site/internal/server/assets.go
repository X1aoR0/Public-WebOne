package server

import "embed"

// embeddedFiles 把模板和静态资源编译进二进制，部署时不需要额外拷贝资源目录。
//
// 这是embed语法，其会将templates/*.html 和static/* 打包成 embeddedFiles
//go:embed templates/*.html static/*
var embeddedFiles embed.FS
