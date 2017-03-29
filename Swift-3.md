import Foundation
import SocketRocket

struct StompCommand {
    static let commandConnect = "CONNECT"
    static let commandSend = "SEND"
    static let commandSubscribe = "SUBSCRIBE"
    static let commandUnsubscribe = "UNSUBSCRIBE"
    static let commandBegin = "BEGIN"
    static let commandCommit = "COMMIT"
    static let commandAbort = "ABORT"
    static let commandAck = "ACK"
    static let commandDisconnect = "DISCONNECT"
    static let commandPing = "\n"
    
    static let controlChar = String(format: "%C", arguments: [0x00])
    
    static let ackClient = "client"
    static let ackAuto = "auto"
    
    static let commandHeaderReceipt = "receipt"
    static let commandHeaderDestination = "destination"
    static let commandHeaderDestinationId = "id"
    static let commandHeaderContentLength = "content-length"
    static let commandHeaderContentType = "content-type"
    static let commandHeaderAck = "ack"
    static let commandHeaderTransaction = "transaction"
    static let commandHeaderMessageId = "message-id"
    static let commandHeaderSubscription = "subscription"
    static let commandHeaderDisconnected = "disconnected"
    static let commandHeaderHeartBeat = "heart-beat"
    static let commandHeaderAcceptVersion = "accept-version"
    
    static let responseHeaderSession = "session"
    static let responseHeaderReceiptId = "receipt-id"
    static let responseHeaderErrorMessage = "message"
    
    static let responseFrameConnected = "CONNECTED"
    static let responseFrameMessage = "MESSAGE"
    static let responseFrameReceipt = "RECEIPT"
    static let responseFrameError = "ERROR"
}

public enum SpringStompMode {
    case AutoMode
    case ClientMode
}

public protocol StomClientSpringDelegate{
    
    func stompClientDidDisconnect(client: StomClientSpring!)
    func stompClientDidConnect(client: StomClientSpring!)
    func stompClient(client: StomClientSpring!, didReceiveMessageWithJSONBody jsonBody: AnyObject?, withHeader header:[String:String]?, withDestination destination: String)
    func serverDidSendError(client: StomClientSpring!, withErrorMessage description: String, detailedErrorMessage message: String?)
    /*func stompClientDidDisconnect(client: AKStompClient!)
    func stompClientWillDisconnect(client: AKStompClient!, withError error: NSError)
    func serverDidSendReceipt(client: AKStompClient!, withReceiptId receiptId: String)
    
    func serverDidSendPing()*/
}

public class StomClientSpring: NSObject, SRWebSocketDelegate{
    
    var socket: SRWebSocket?
    var sessionId: String?
    var delegate: StomClientSpringDelegate!
    var connectionHeaders: [String: String]?
    public var certificateCheckEnabled = true
    
    private var urlRequest: NSURLRequest?
    
    // MARK: STOMP CONECT
    
    //Conexion sin headers
    public func openSocketWithURLRequest(request: NSURLRequest, delegate: StomClientSpringDelegate) {
        self.delegate = delegate
        self.urlRequest = request
        
        openSocket()
    }
    
    //Conexion con headers
    public func openSocketWithURLRequest(request: NSURLRequest, delegate: StomClientSpringDelegate, connectionHeaders: [String: String]?) {
        self.connectionHeaders = connectionHeaders
        openSocketWithURLRequest(request: request, delegate: delegate)
    }
    
    //funcion privada para abrir la conexion del Socket
    private func openSocket() {
        
        if socket == nil || socket?.readyState == .CLOSED {
            
            if certificateCheckEnabled == true {
                self.socket = SRWebSocket(urlRequest: urlRequest as URLRequest!)
            } else {
                self.socket = SRWebSocket(urlRequest: urlRequest as URLRequest!, protocols: [], allowsUntrustedSSLCertificates: true)
            }
            
            socket!.delegate = self
            socket!.open()
        }
    }
    
    //Lanza FRAME CONECT
    private func connect() {
        if socket?.readyState == .OPEN {
            // at the moment only anonymous logins
            self.sendFrame(command: StompCommands.commandConnect, header: connectionHeaders, body: nil)
        } else {
            self.openSocket()
        }
    }
    
    //lanza FRAME DISCCONECT
    public func disconnect() {
        var headerToSend = [String: String]()
        headerToSend[StompCommands.commandDisconnect] = String(Int(NSDate().timeIntervalSince1970))
        sendFrame(command: StompCommands.commandDisconnect, header: headerToSend, body: nil)
    }
    
     //SUBSCRIBE
    public func subscribeToDestination(destination: String) {
        
        subscribeToDestination(destination: destination, withAck: .AutoMode, id: "suma")
    }
    
    
    //SUBSCRIBE ID
    public func subscribeToDestination(destination: String, withAck ackMode: SpringStompMode, id: String) {
        var ack = ""
        switch ackMode {
        case SpringStompMode.ClientMode:
            ack = StompCommands.ackClient
            break
        default:
            ack = StompCommands.ackAuto
            break
        }
        
        let headers = [StompCommands.commandHeaderDestination: destination, StompCommands.commandHeaderAck: ack, StompCommands.commandHeaderDestinationId: id]
        
        self.sendFrame(command: StompCommands.commandSubscribe, header: headers, body: nil)
    }
    
    //SEND
    public func sendMessage(message: AnyObject, toDestination destination: String, withHeaders headers: [String: String]?, withReceipt receipt: String?) {
        var headersToSend = [String: String]()
        if let headers = headers {
            headersToSend = headers
        }
        
        // Setting up the receipt.
        if let receipt = receipt {
            headersToSend[StompCommands.commandHeaderReceipt] = receipt
        }
        
        headersToSend[StompCommands.commandHeaderDestination] = destination
        
        if headersToSend[StompCommands.commandHeaderContentType] == nil {
            headersToSend[StompCommands.commandHeaderContentType] = "application/json"
        }
        
        sendFrame(command: StompCommands.commandSend, header: headersToSend, body: message as AnyObject?)
    }
    
    //MARK FUNCIONES EXTRAS
    
    public func sendJSONForDict(dict: AnyObject, toDestination destination: String) {
        do {
            let theJSONData = try JSONSerialization.data(withJSONObject: dict, options: JSONSerialization.WritingOptions())
            let theJSONText = String(data: theJSONData, encoding: String.Encoding.utf8)
            //print(theJSONText!)
            let header = [StompCommands.commandHeaderContentType:"application/json;charset=UTF-8"]
            sendMessage(message: theJSONText! as AnyObject, toDestination: destination, withHeaders: header, withReceipt: nil)
        } catch {
            print("error serializing JSON: \(error)")
        }
    }
    
    private func sendFrame(command: String?, header: [String: String]?, body: AnyObject?) {
        if socket?.readyState == .OPEN {
            var frameString = ""
            if command != nil {
                frameString = command! + "\n"
            }
            
            if let header = header {
                for (key, value) in header {
                    frameString += key
                    frameString += ":"
                    frameString += value
                    frameString += "\n"
                }
            }
            
            if let body = body as? String {
                frameString += "\n"
                frameString += body
            } else if let _ = body as? NSData {
                //ak, 20151015: do we need to implemenet this?
            }
            
            if body == nil {
                frameString += "\n"
            }
            
            frameString += StompCommands.controlChar
            
            print(frameString)
            
            if socket?.readyState == .OPEN {
                socket?.send(frameString)
            } else {
                print("no socket connection")
                DispatchQueue.main.async {
                     self.delegate.stompClientDidDisconnect(client: self)
                }
                
                
            }
        }
    }
    
    private func dictForJSONString(jsonStr: String?) -> AnyObject? {
        if let jsonStr = jsonStr {
            do {
                if let data = jsonStr.data(using: String.Encoding.utf8) {
                    let json = try JSONSerialization.jsonObject(with: data, options: .allowFragments)
                    return json as AnyObject?
                }
            } catch {
                print("error serializing JSON: \(error)")
            }
        }
        return nil
    }
    
    private func receiveFrame(command: String, headers: [String: String], body: String?) {
        if command == StompCommands.responseFrameConnected {
            // Connected
            if let sessId = headers[StompCommands.responseHeaderSession] {
                sessionId = sessId
                print("Conectado con la sesion: \(sessionId)")
            }
            
            if let delegate = delegate {
              
              DispatchQueue.main.async {
                delegate.stompClientDidConnect(client: self)
              }
                
            }
        } else if command == StompCommands.responseFrameMessage {
            // Resonse
            print("MESSAGE:\(headers)")
            
            /*if headers["destination"] == "/topic/precios.USD.1.0"{
                
                //print("CUERPO: \(body)")
                
                let json = dictForJSONString(jsonStr: body)
                
                print("JSON: \(json)")
                
                //txtMesnajes.text = txtMesnajes.text + "\n" + (json?.description)!
                
            }*/
            
            if headers["content-type"]?.lowercased().contains("application/json") != nil {
             if let delegate = delegate {
                
                DispatchQueue.main.async {
                    
                    delegate.stompClient(client: self, didReceiveMessageWithJSONBody: self.dictForJSONString(jsonStr: body), withHeader: headers, withDestination: self.destinationFromHeader(header: headers))
                    
                }
                
                
             }
             } else {
             // TODO: send binary data back
             }
        } else if command == StompCommands.responseFrameReceipt {
            // Receipt
            print("RECEIPT")
            /*if let delegate = delegate {
             if let receiptId = headers[StompCommands.responseHeaderReceiptId] {
             dispatch_async(dispatch_get_main_queue(),{
             delegate.serverDidSendReceipt(self, withReceiptId: receiptId)
             })
             }
             }*/
        } else if command.characters.count == 0 {
            // Pong from the server
            print("Pong from the server")
            /*socket?.send(StompCommands.commandPing)
             
             if let delegate = delegate {
             dispatch_async(dispatch_get_main_queue(),{
             delegate.serverDidSendPing()
             })
             }*/
        } else if command == StompCommands.responseFrameError {
            // Error
            
            print("Error")
            /*if let delegate = delegate {
             if let msg = headers[StompCommands.responseHeaderErrorMessage] {
             dispatch_async(dispatch_get_main_queue(),{
             delegate.serverDidSendError(self, withErrorMessage: msg, detailedErrorMessage: body)
             })
             }
             }*/
        }
    }

    private func destinationFromHeader(header: [String: String]) -> String {
        for (key, _) in header {
            if key == "destination" {
                let destination = header[key]!
                return destination
            }
        }
        return ""
    }
    
    // MARK: SRWebSocketDelegate
    
    public func webSocketDidOpen(_ webSocket: SRWebSocket!) {
        print("Conexion Abierta")
        connect()
    }
    
    public func webSocket(_ webSocket: SRWebSocket!, didFailWithError error: Error!) {
        print("didFailWithError: \(error)")
        
         if (delegate) != nil {
           DispatchQueue.main.async {
                self.delegate.serverDidSendError(client: self, withErrorMessage: "", detailedErrorMessage: error as! String?)
            }
        }
    }
    
    public func webSocket(_ webSocket: SRWebSocket!, didReceiveMessage message: Any!) {
        
        print("Recibe un mensaje\(message)")
        
        func processString(string: String) {
            var contents = string.components(separatedBy: "\n")
            
            if contents.first == "" {
                contents.removeFirst()
            }
            
            if let command = contents.first {
                var headers = [String: String]()
                var body = ""
                var hasHeaders  = false
                
                contents.removeFirst()
                for line in contents {
                    if hasHeaders == true {
                        body += line
                    } else {
                        if line == "" {
                            hasHeaders = true
                        } else {
                            let parts = line.components(separatedBy: ":")
                            if let key = parts.first {
                                if key == "session"{
                                    
                                    headers[key] = parts[1] + ":" + parts[2] + ":" + parts[3]
                                    
                                }else{
                                    
                                    headers[key] = parts.last
                                }
                                
                            }
                        }
                    }
                }
                
                //remove garbage from body
                if body.hasSuffix("\0") {
                    body = body.replacingOccurrences(of: "\0", with: "")
                }
                
                receiveFrame(command: command, headers: headers, body: body)
                
            }
        }
        
        if let strData = message as? NSData {
            if let msg = String(data: strData as Data, encoding: String.Encoding.utf8) {
                processString(string: msg)
            }
        } else if let str = message as? String {
            processString(string: str)
        }
        
        
        
    }
    
    public func webSocket(_ webSocket: SRWebSocket!, didReceivePong pongPayload: Data!) {
        print("Recibe Pong")
    }
    
    public func webSocket(_ webSocket: SRWebSocket!, didCloseWithCode code: Int, reason: String!, wasClean: Bool) {
        
        print("didCloseWithCode \(code), reason: \(reason)")
        if let delegate = delegate {
            
            DispatchQueue.main.async {
                delegate.stompClientDidDisconnect(client: self)
            }
        }
        
    }




}


