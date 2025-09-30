package logger

import (
	"log"
	"os"
	"runtime"
	"strings"
)

var DEBUG = strings.ToLower(os.Getenv("TEMPURA_DEBUG"))

func init() {
	log.SetFlags(log.Ldate | log.Ltime)
}

func Panic(v ...any) {
	log.Panic(getCallerInfo(), ": [Fatal] ", v)
}
func Panicf(format string, v ...any) {
	log.Panicf(getCallerInfo()+":  [Fatal] "+format, v...)
}

func Error(v ...any) {
	log.Print(getCallerInfo(), ": [Error] ", v)
}
func Errorf(format string, v ...any) {
	log.Printf(getCallerInfo()+": [Error] "+format, v...)
}

func Info(v ...any) {
	if DEBUG == "true" {
		log.Print(getCallerInfo(), ": [Info] ", v)
	}
}

func Infof(format string, v ...any) {
	if DEBUG == "true" {
		log.Printf(getCallerInfo()+": [Info] "+format, v...)
	}
}

func getCallerInfo() string {
	_, file, _, _ := runtime.Caller(2)
	return file
}
