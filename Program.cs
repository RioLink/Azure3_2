using System;
using System.Text.Json;
using System.Threading.Tasks;
using Azure.Storage.Queues;
using Azure.Storage.Queues.Models;
using System.IO;

namespace AzureQueueLogging
{
    public class LogMessage
    {
        public string type { get; set; }
        public string message { get; set; }
        public string timestamp { get; set; }
        public string username { get; set; }
    }

    internal class Program
    {
        private const string QueueInfo = "logs-info";
        private const string QueueErrors = "logs-errors";

        private const string LocalLogFile = "processed_logs.txt";

        static async Task Main()
        {
            Console.OutputEncoding = System.Text.Encoding.UTF8;

            string? conn =
                Environment.GetEnvironmentVariable("AZURE_STORAGE_CONNECTION_STRING");

            if (string.IsNullOrWhiteSpace(conn))
            {
                Console.WriteLine("Помилка: AZURE_STORAGE_CONNECTION_STRING не знайдено.");
                return;
            }

            QueueClient infoQueue = new QueueClient(conn, QueueInfo);
            QueueClient errQueue = new QueueClient(conn, QueueErrors);

            await infoQueue.CreateIfNotExistsAsync();
            await errQueue.CreateIfNotExistsAsync();

            Console.WriteLine("Черги створені:\n - logs-info\n - logs-errors\n");

            bool exit = false;

            while (!exit)
            {
                Console.WriteLine("========== МЕНЮ ==========");
                Console.WriteLine("1. Додати INFO лог");
                Console.WriteLine("2. Додати ERROR лог");
                Console.WriteLine("3. Переглянути 5 останніх логів (Peek)");
                Console.WriteLine("4. Отримати та обробити логи (Receive + Delete)");
                Console.WriteLine("0. Вихід");
                Console.Write("Ваш вибір: ");

                string? choice = Console.ReadLine();
                Console.WriteLine();

                switch (choice)
                {
                    case "1":
                        await AddLogAsync(infoQueue, "info");
                        break;
                    case "2":
                        await AddLogAsync(errQueue, "error");
                        break;
                    case "3":
                        await PeekLast5Async(infoQueue, errQueue);
                        break;
                    case "4":
                        await ReceiveAndProcessAsync(infoQueue, errQueue);
                        break;
                    case "0":
                        exit = true;
                        break;
                    default:
                        Console.WriteLine("Невірна опція.\n");
                        break;
                }
            }
        }

        private static async Task AddLogAsync(QueueClient queue, string type)
        {
            Console.Write("Введіть імʼя користувача: ");
            string? username = Console.ReadLine();

            Console.Write("Опис дії (message): ");
            string? msg = Console.ReadLine();

            if (string.IsNullOrWhiteSpace(msg) || string.IsNullOrWhiteSpace(username))
            {
                Console.WriteLine("Помилка: поля не можуть бути порожніми.\n");
                return;
            }

            var log = new LogMessage
            {
                type = type,
                message = msg,
                timestamp = DateTime.UtcNow.ToString("O"),
                username = username.Trim()
            };

            string json = JsonSerializer.Serialize(log);

            TimeSpan? ttl = type == "error"
                ? (TimeSpan?)null
                : TimeSpan.FromHours(1);

            await queue.SendMessageAsync(json, timeToLive: ttl);

            Console.WriteLine($"Лог типу {type.ToUpper()} додано:\n{json}\n");
        }


        private static async Task PeekLast5Async(QueueClient info, QueueClient errors)
        {
            Console.WriteLine("INFO логи:");
            var infoLogs = await info.PeekMessagesAsync(5);
            PrintLogs(infoLogs);

            Console.WriteLine("ERROR логи:");
            var errLogs = await errors.PeekMessagesAsync(5);
            PrintLogs(errLogs);

            Console.WriteLine();
        }

        private static void PrintLogs(PeekedMessage[] logs)
        {
            if (logs.Length == 0)
            {
                Console.WriteLine("(немає повідомлень)");
                return;
            }

            foreach (var msg in logs)
            {
                try
                {
                    var log = JsonSerializer.Deserialize<LogMessage>(msg.Body.ToString());
                    Console.WriteLine($"- [{log?.type}] {log?.timestamp}");
                    Console.WriteLine($"  User: {log?.username}");
                    Console.WriteLine($"  Msg : {log?.message}");
                }
                catch
                {
                    Console.WriteLine($"RAW: {msg.Body}");
                }
            }
        }


        private static async Task ReceiveAndProcessAsync(QueueClient info, QueueClient errors)
        {
            Console.WriteLine("Отримання 5 INFO логів...");
            var infoResponse = await info.ReceiveMessagesAsync(5, visibilityTimeout: TimeSpan.FromSeconds(5));
            QueueMessage[] infoLogs = infoResponse.Value;

            Console.WriteLine("Отримання 5 ERROR логів...");
            var errResponse = await errors.ReceiveMessagesAsync(5, visibilityTimeout: TimeSpan.FromSeconds(5));
            QueueMessage[] errLogs = errResponse.Value;

            if (infoLogs.Length == 0 && errLogs.Length == 0)
            {
                Console.WriteLine("Немає логів для обробки.\n");
                return;
            }

            Console.WriteLine("Обробка повідомлень (delete)...");
            await ProcessMessages(info, infoLogs);
            await ProcessMessages(errors, errLogs);

            Console.WriteLine("\nУсі отримані логи оброблено та записано у файл.\n");
        }

        private static async Task ProcessMessages(QueueClient queue, QueueMessage[] msgs)
        {
            foreach (var m in msgs)
            {
                string body = m.Body.ToString();

                File.AppendAllText(LocalLogFile, body + Environment.NewLine);

                await queue.DeleteMessageAsync(m.MessageId, m.PopReceipt);

                Console.WriteLine($"Видалено лог: {body}");
            }
        }
    }
}
