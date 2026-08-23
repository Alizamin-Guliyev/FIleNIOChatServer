import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputFilter;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.util.Scanner;
import java.util.UUID;

public class ChatClient {

    private static final String FILTER_PATTERN =
            "ChatMessage;java.lang.String;maxdepth=10;maxarray=100000;!*";

    private final String host;
    private final int port;
    private final String senderName;

    private final String sessionToken;

    private SocketChannel channel;

    public ChatClient(String host, int port, String senderName) {
        this.host = host;
        this.port = port;
        this.senderName = senderName;
        this.sessionToken = UUID.randomUUID().toString();
    }

    public void start() throws IOException {
        channel = SocketChannel.open(new InetSocketAddress(host, port));
        channel.configureBlocking(true);
        System.out.println("Serverə qoşuldu: " + host + ":" + port);

        Thread readerThread = new Thread(this::listenForMessages);
        readerThread.setDaemon(true);
        readerThread.start();

        Scanner scanner = new Scanner(System.in);
        System.out.println("Mesajınızı yazın (çıxmaq üçün /exit):");
        while (true) {
            String line = scanner.nextLine();
            if ("/exit".equalsIgnoreCase(line)) {
                break;
            }
            ChatMessage msg = new ChatMessage(senderName, line, sessionToken);
            sendMessage(msg);
        }
        channel.close();
    }

    private void sendMessage(ChatMessage msg) throws IOException {
        byte[] data = serialize(msg);
        ByteBuffer buf = ByteBuffer.allocate(4 + data.length);
        buf.putInt(data.length);
        buf.put(data);
        buf.flip();
        while (buf.hasRemaining()) {
            channel.write(buf);
        }
    }

    private void listenForMessages() {
        ByteBuffer buffer = ByteBuffer.allocate(4096);
        try {
            while (true) {
                int readCount = channel.read(buffer);
                if (readCount == -1) {
                    System.out.println("Server bağlantını kəsdi.");
                    break;
                }
                buffer.flip();
                while (buffer.remaining() >= 4) {
                    buffer.mark();
                    int len = buffer.getInt();
                    if (buffer.remaining() < len) {
                        buffer.reset();
                        break;
                    }
                    byte[] data = new byte[len];
                    buffer.get(data);
                    ChatMessage msg = deserialize(data);
                    if (msg != null) {
                        System.out.println("\n" + msg);
                    }
                }
                buffer.compact();
            }
        } catch (IOException e) {
            System.out.println("Bağlantı kəsildi: " + e.getMessage());
        }
    }

    private byte[] serialize(ChatMessage msg) throws IOException {
        try (ByteArrayOutputStream bos = new ByteArrayOutputStream();
             ObjectOutputStream oos = new ObjectOutputStream(bos)) {
            oos.writeObject(msg);
            return bos.toByteArray();
        }
    }

    private ChatMessage deserialize(byte[] data) {
        try (ByteArrayInputStream bis = new ByteArrayInputStream(data);
             ObjectInputStream ois = new ObjectInputStream(bis)) {
            ois.setObjectInputFilter(ObjectInputFilter.Config.createFilter(FILTER_PATTERN));
            Object obj = ois.readObject();
            return obj instanceof ChatMessage ? (ChatMessage) obj : null;
        } catch (Exception e) {
            System.err.println("Deserializasiya rədd edildi: " + e.getMessage());
            return null;
        }
    }

    public static void main(String[] args) throws IOException {
        if (args.length < 3) {
            System.out.println("İstifadə: java ChatClient <host> <port> <ad>");
            return;
        }
        new ChatClient(args[0], Integer.parseInt(args[1]), args[2]).start();
    }
}