package main

import (
	"fmt"
	"net/http"

	"github.com/gorilla/websocket"
)

var upgrader=websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

func main(){
	http.HandleFunc("/ws",handleWebSocket)

	fmt.Println("Websocket server started")
	err:=http.ListenAndServe(":8080",nil); if err!=nil{
		fmt.Println("Error starting server: ",err)
	}
}

func handleWebSocket(w http.ResponseWriter,r *http.Request){
	conn,err:=upgrader.Upgrade(w,r,nil)
	if err!=nil{
		fmt.Println("Error upgrading connection")
		return
	}
	defer conn.Close()
	fmt.Println("Client connected")
	for{
		messageType,message, err:=conn.ReadMessage()
		if err!=nil{
			fmt.Println("Error reading message: ",err)
		}
		fmt.Println("Message Received: ",string(message))
		conn.WriteMessage(messageType,message)

	}
}