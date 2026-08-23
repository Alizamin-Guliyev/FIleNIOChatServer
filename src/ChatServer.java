import java.io.*;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

public class ChatServer {

    private static final int PORT = 5000;
    private static final String LOG_FILE = "chat_log.txt";
    private static final String HISTORY_FILE = "chat_history.dat";
    private static final String FILTER_PATTERN =
            "ChatMessage;java.lang.String;java.util.ArrayList;java.util.List;"
                    + "maxdepth=10;maxarray=100000;maxrefs=100000;!*";

    private final Selector selector;
    private final ServerSocketChannel serverChannel;

    private final Map<SocketChannel, ByteBuffer> readBuffers = new HashMap<>();
    private final Map<SocketChannel, Deque<ByteBuffer>> pendingWrites = new HashMap<>();
    private final List<ChatMessage> history = new ArrayList<>();

    private BufferedWriter logWriter;

    public ChatServer() throws IOException {
        selector = Selector.open();
        serverChannel = ServerSocketChannel.open();
        serverChannel.bind(new InetSocketAddress(PORT));
        serverChannel.configureBlocking(false);
        serverChannel.register(selector, SelectionKey.OP_ACCEPT);

        logWriter = new BufferedWriter(new FileWriter(LOG_FILE, true));
        loadHistory();
    }

    public void start() throws IOException {
        System.out.println("Server " + PORT + " portunda başladı...");
        Runtime.getRuntime().addShutdownHook(new Thread(this::shutdown));

        while (true) {
            selector.select();
            Iterator<SelectionKey> it = selector.selectedKeys().iterator();
            while (it.hasNext()) {
                SelectionKey key = it.next();
                it.remove();
                try {
                    if (!key.isValid()) {
                        continue;
                    }
                    if (key.isAcceptable()) {
                        handleAccept();
                    } else if (key.isReadable()) {
                        handleRead(key);
                    } else if (key.isWritable()) {
                        handleWrite(key);
                    }
                } catch (IOException e) {
                    closeClient((SocketChannel) key.channel(), key);
                }
            }
        }
    }

    private void handleAccept() throws IOException {
        SocketChannel client = serverChannel.accept();
        if (client == null) {
            return;
        }
        client.configureBlocking(false);
        client.register(selector, SelectionKey.OP_READ);
        readBuffers.put(client, ByteBuffer.allocate(4096));
        pendingWrites.put(client, new ArrayDeque<>());

        System.out.println("Yeni client qoşuldu: " + client.getRemoteAddress());
        for (ChatMessage msg : history) {
            queueMessage(client, msg);
        }
    }

    private void handleRead(SelectionKey key) {
        SocketChannel client = (SocketChannel) key.channel();
        ByteBuffer buffer = readBuffers.get(client);

        int readCount;
        try {
            readCount = client.read(buffer);
        } catch (IOException e) {
            closeClient(client, key);
            return;
        }

        if (readCount == -1) {
            closeClient(client, key);
            return;
        }

        buffer.flip();
        while (buffer.remaining() >= 4) {
            buffer.mark();
            int len = buffer.getInt();
            if (len < 0 || len > 10_000_000) {
                closeClient(client, key);
                return;
            }
            if (buffer.remaining() < len) {
                buffer.reset();
                break;
            }
            byte[] data = new byte[len];
            buffer.get(data);

            ChatMessage msg = deserialize(data);
            if (msg != null) {
                System.out.println("Alındı: " + msg);
                logMessage(msg);
                history.add(msg);
                broadcast(msg, client);
            }
        }
        buffer.compact();

        if (buffer.position() == buffer.capacity()) {
            ByteBuffer bigger = ByteBuffer.allocate(buffer.capacity() * 2);
            buffer.flip();
            bigger.put(buffer);
            readBuffers.put(client, bigger);
        }
    }

    private void handleWrite(SelectionKey key) throws IOException {
        SocketChannel client = (SocketChannel) key.channel();
        Deque<ByteBuffer> queue = pendingWrites.get(client);
        if (queue == null) {
            return;
        }

        while (!queue.isEmpty()) {
            ByteBuffer buf = queue.peek();
            client.write(buf);
            if (buf.hasRemaining()) {
                return;
            }
            queue.poll();
        }

        key.interestOps(SelectionKey.OP_READ);
    }

    private void broadcast(ChatMessage msg, SocketChannel sender) {
        for (SocketChannel client : readBuffers.keySet()) {
            if (client != sender) {
                queueMessage(client, msg);
            }
        }
    }

    private void queueMessage(SocketChannel client, ChatMessage msg) {
        byte[] data = serialize(msg);
        if (data == null) {
            return;
        }
        ByteBuffer buf = ByteBuffer.allocate(4 + data.length);
        buf.putInt(data.length);
        buf.put(data);
        buf.flip();

        Deque<ByteBuffer> queue = pendingWrites.get(client);
        if (queue == null) {
            return;
        }
        queue.add(buf);

        SelectionKey key = client.keyFor(selector);
        if (key != null && key.isValid()) {
            key.interestOps(SelectionKey.OP_READ | SelectionKey.OP_WRITE);
        }
    }

    private void closeClient(SocketChannel client, SelectionKey key) {
        try {
            System.out.println("Client bağlandı: " + client.getRemoteAddress());
        } catch (IOException ignored) {
            // Bağlantı artıq kəsilib, ünvan oxuna bilmir - problem deyil.
        }
        readBuffers.remove(client);
        pendingWrites.remove(client);
        if (key != null) {
            key.cancel();
        }
        try {
            client.close();
        } catch (IOException ignored) {
            // Kanal artıq bağlıdır.
        }
    }


    private byte[] serialize(ChatMessage msg) {
        try (ByteArrayOutputStream bos = new ByteArrayOutputStream();
             ObjectOutputStream oos = new ObjectOutputStream(bos)) {
            oos.writeObject(msg);
            return bos.toByteArray();
        } catch (IOException e) {
            System.err.println("Serializasiya xətası: " + e.getMessage());
            return null;
        }
    }

    private ChatMessage deserialize(byte[] data) {
        try (ByteArrayInputStream bis = new ByteArrayInputStream(data);
             ObjectInputStream ois = new ObjectInputStream(bis)) {
            ois.setObjectInputFilter(ObjectInputFilter.Config.createFilter(FILTER_PATTERN));
            Object obj = ois.readObject();
            if (obj instanceof ChatMessage) {
                return (ChatMessage) obj;
            }
            return null;
        } catch (Exception e) {
            // Filtr tərəfindən rədd edilmiş və ya zədələnmiş məlumat bura düşür.
            System.err.println("Deserializasiya rədd edildi: " + e.getMessage());
            return null;
        }
    }

    private void logMessage(ChatMessage msg) {
        try {
            logWriter.write(msg.toString());
            logWriter.newLine();
            logWriter.flush();
        } catch (IOException e) {
            System.err.println("Log yazma xətası: " + e.getMessage());
        }
    }

    @SuppressWarnings("unchecked")
    private void loadHistory() {
        File file = new File(HISTORY_FILE);
        if (!file.exists()) {
            return;
        }
        try (ObjectInputStream ois = new ObjectInputStream(new FileInputStream(file))) {
            ois.setObjectInputFilter(ObjectInputFilter.Config.createFilter(FILTER_PATTERN));
            Object obj = ois.readObject();
            if (obj instanceof List<?>) {
                history.addAll((List<ChatMessage>) obj);
                System.out.println("Tarixçə yükləndi: " + history.size() + " mesaj");
            }
        } catch (Exception e) {
            System.err.println("Tarixçə yüklənmədi (fayl boş/zədəli ola bilər): " + e.getMessage());
        }
    }

    private void saveHistory() {
        try (ObjectOutputStream oos = new ObjectOutputStream(new FileOutputStream(HISTORY_FILE))) {
            oos.writeObject(history);
        } catch (IOException e) {
            System.err.println("Tarixçə yadda saxlanılmadı: " + e.getMessage());
        }
    }

    private void shutdown() {
        saveHistory();
        try {
            logWriter.close();
        } catch (IOException ignored) {

        }
        System.out.println("Server bağlanır, tarixçə " + HISTORY_FILE + " faylına yazıldı.");
    }

    public static void main(String[] args) throws IOException {
        new ChatServer().start();
    }
}