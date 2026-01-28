echo "hello world"

#step 1 reading a specific file
a_path="/Users/bikash/BikAnksha/study/Akanksha/repo/crud-h2/src/main/shell/test1/a.txt"
RESULT_PATH="/Users/bikash/BikAnksha/study/Akanksha/repo/crud-h2/src/main/shell/test1/result.txt"
rm -rf "$RESULT_PATH"
echo "Reading contents of: $a_path"
while IFS= read -r line || [ -n "$line" ]; do
    NOW=$(date '+%Y-%m-%d')
    echo "$NOW: $line " >> "$RESULT_PATH"
    echo "Line content: $line"
done < "$a_path"
#step printing the contents of the file to the terminal






#step 3 copy the content of the file to result.txt






#step 4 read /copy and append the content of b to result.txt